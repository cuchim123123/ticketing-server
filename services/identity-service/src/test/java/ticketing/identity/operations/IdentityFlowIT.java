package ticketing.identity.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ticketing.identity.bootstrap.IdentityApplication;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleCommand;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleHandler;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = IdentityApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "management.server.port=0",
      "spring.flyway.enabled=true",
      "spring.jpa.hibernate.ddl-auto=validate",
      "management.otlp.tracing.export.enabled=false"
    })
final class IdentityFlowIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  @DynamicPropertySource
  static void registerPostgres(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
  }

  @LocalServerPort private int port;
  @LocalManagementPort private int managementPort;
  @Autowired private TestRestTemplate restTemplate;
  @Autowired private AssignRoleHandler assignRoleHandler;
  @Autowired private JdbcTemplate jdbcTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void executesRs256AuthJwksFamilyReuseRevocationLeasesRbacAndGroupDaoFlows() throws Exception {
    String root = "http://127.0.0.1:" + port;
    String base = root + "/api/v1";

    // 1. Public JWKS exposes RS256 public key
    var jwksResp = restTemplate.getForEntity(root + "/.well-known/jwks.json", JsonNode.class);
    assertEquals(HttpStatus.OK, jwksResp.getStatusCode());
    assertNotNull(jwksResp.getBody());
    JsonNode jwk = jwksResp.getBody().get("keys").get(0);
    assertEquals("RSA", jwk.get("kty").asText());
    assertEquals("RS256", jwk.get("alg").asText());
    assertEquals("identity-rsa-v1", jwk.get("kid").asText());

    // 2. Register and verify RS256 JWT header
    var regResponse =
        restTemplate.postForEntity(
            base + "/auth/register",
            Map.of(
                "email", "Alice@Ticketing.IO",
                "displayName", "Alice Nguyen",
                "password", "StrongPass!2026"),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, regResponse.getStatusCode());
    JsonNode regBody = regResponse.getBody();
    assertNotNull(regBody);
    UUID userId = UUID.fromString(regBody.get("userId").asText());
    assertEquals("alice@ticketing.io", regBody.get("email").asText());
    String accessToken = regBody.get("accessToken").asText();
    String refreshToken = regBody.get("refreshToken").asText();

    JsonNode header =
        objectMapper.readTree(
            new String(
                Base64.getUrlDecoder().decode(accessToken.split("\\.")[0]),
                StandardCharsets.UTF_8));
    assertEquals("RS256", header.get("alg").asText());
    assertEquals("identity-rsa-v1", header.get("kid").asText());

    var dupResponse =
        restTemplate.postForEntity(
            base + "/auth/register",
            Map.of(
                "email", "alice@ticketing.io",
                "displayName", "Duplicate",
                "password", "StrongPass!2026"),
            JsonNode.class);
    assertEquals(HttpStatus.CONFLICT, dupResponse.getStatusCode());

    // 3. Profile read via AccountReadPort DAO
    var meResp =
        restTemplate.exchange(
            base + "/users/me",
            HttpMethod.GET,
            new HttpEntity<>(bearer(accessToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, meResp.getStatusCode());
    assertNotNull(meResp.getBody());
    assertEquals("Alice Nguyen", meResp.getBody().get("displayName").asText());

    var deniedAdmin =
        restTemplate.exchange(
            base + "/admin/customer-groups",
            HttpMethod.POST,
            new HttpEntity<>(
                Map.of("name", "Early Fans", "description", "Presale cohort"),
                bearerJson(accessToken)),
            JsonNode.class);
    assertEquals(HttpStatus.FORBIDDEN, deniedAdmin.getStatusCode());

    // 4. Refresh rotation + reuse detection revokes entire session family atomically
    var refreshed =
        restTemplate.postForEntity(
            base + "/auth/refresh", Map.of("refreshToken", refreshToken), JsonNode.class);
    assertEquals(HttpStatus.OK, refreshed.getStatusCode());
    assertNotNull(refreshed.getBody());
    String rotatedRefresh = refreshed.getBody().get("refreshToken").asText();
    assertNotEquals(refreshToken, rotatedRefresh);

    // Replay of already-rotated token triggers family revocation
    var replayOld =
        restTemplate.postForEntity(
            base + "/auth/refresh", Map.of("refreshToken", refreshToken), JsonNode.class);
    assertEquals(HttpStatus.UNAUTHORIZED, replayOld.getStatusCode());

    // Because the family was revoked on reuse, even the descendant rotatedRefresh MUST now fail!
    var revokedDescendant =
        restTemplate.postForEntity(
            base + "/auth/refresh", Map.of("refreshToken", rotatedRefresh), JsonNode.class);
    assertEquals(HttpStatus.UNAUTHORIZED, revokedDescendant.getStatusCode());

    // 5. Assign admin role atomically with outbox via TransactionRunner, add group member, issue
    // lease
    assignRoleHandler.handle(new AssignRoleCommand(userId, "ORGANIZER_ADMIN"));
    var adminLogin =
        restTemplate.postForEntity(
            base + "/auth/login",
            Map.of("email", "alice@ticketing.io", "password", "StrongPass!2026"),
            JsonNode.class);
    assertEquals(HttpStatus.OK, adminLogin.getStatusCode());
    assertNotNull(adminLogin.getBody());
    String adminToken = adminLogin.getBody().get("accessToken").asText();

    var groupResp =
        restTemplate.exchange(
            base + "/admin/customer-groups",
            HttpMethod.POST,
            new HttpEntity<>(
                Map.of("name", "VIP Presale", "description", "Verified presale group"),
                bearerJson(adminToken)),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, groupResp.getStatusCode());
    assertNotNull(groupResp.getBody());
    String groupId = groupResp.getBody().get("groupId").asText();

    var addMemberResp =
        restTemplate.exchange(
            base + "/admin/customer-groups/" + groupId + "/members/" + userId,
            HttpMethod.PUT,
            new HttpEntity<>(bearer(adminToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, addMemberResp.getStatusCode());

    // Re-login MUST carry active customer group IDs in JWT "groups" claim!
    var postGroupLogin =
        restTemplate.postForEntity(
            base + "/auth/login",
            Map.of("email", "alice@ticketing.io", "password", "StrongPass!2026"),
            JsonNode.class);
    assertEquals(HttpStatus.OK, postGroupLogin.getStatusCode());
    String postGroupJwt = postGroupLogin.getBody().get("accessToken").asText();
    JsonNode postGroupPayload =
        objectMapper.readTree(
            new String(
                Base64.getUrlDecoder().decode(postGroupJwt.split("\\.")[1]),
                StandardCharsets.UTF_8));
    assertTrue(postGroupPayload.has("groups"));
    assertEquals(1, postGroupPayload.get("groups").size());
    assertEquals(groupId, postGroupPayload.get("groups").get(0).asText());

    // Assign INTERNAL_SERVICE role succeeds
    assignRoleHandler.handle(new AssignRoleCommand(userId, "INTERNAL_SERVICE"));

    // 6. Query read DAOs for users & customer groups
    var usersList =
        restTemplate.exchange(
            base + "/admin/users",
            HttpMethod.GET,
            new HttpEntity<>(bearer(adminToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, usersList.getStatusCode());
    assertEquals(1, usersList.getBody().get("users").size());

    var groupsList =
        restTemplate.exchange(
            base + "/admin/customer-groups",
            HttpMethod.GET,
            new HttpEntity<>(bearer(adminToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, groupsList.getStatusCode());
    assertEquals(1, groupsList.getBody().get("groups").size());

    // 7. Short RS256 Reservation Authorization Lease (<= 15s) carries current eligibility & groups
    var leaseResp =
        restTemplate.exchange(
            base + "/internal/authorization-leases",
            HttpMethod.POST,
            new HttpEntity<>(
                Map.of(
                    "userId", userId.toString(),
                    "campaignId", UUID.randomUUID().toString(),
                    "scope", "RESERVE"),
                bearerJson(adminToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, leaseResp.getStatusCode());
    assertNotNull(leaseResp.getBody());
    Instant issuedAt = Instant.parse(leaseResp.getBody().get("issuedAt").asText());
    Instant expiresAt = Instant.parse(leaseResp.getBody().get("expiresAt").asText());
    assertTrue(expiresAt.getEpochSecond() - issuedAt.getEpochSecond() <= 15L);
    assertEquals(1, leaseResp.getBody().get("groupIds").size());
    assertEquals(groupId, leaseResp.getBody().get("groupIds").get(0).asText());

    Long eligibilityVersion =
        jdbcTemplate.queryForObject(
            "SELECT eligibility_version FROM users WHERE id = ?", Long.class, userId);
    assertNotNull(eligibilityVersion);
    assertTrue(eligibilityVersion >= 3L);
    Integer outboxCount =
        jdbcTemplate.queryForObject("SELECT COUNT(*) FROM kafka_outbox_events", Integer.class);
    assertNotNull(outboxCount);
    assertTrue(outboxCount >= 2);

    var health =
        restTemplate.getForEntity(
            "http://127.0.0.1:" + managementPort + "/actuator/health/readiness", String.class);
    assertEquals(HttpStatus.OK, health.getStatusCode());
  }

  private static HttpHeaders bearer(String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setBearerAuth(token);
    return headers;
  }

  private static HttpHeaders bearerJson(String token) {
    HttpHeaders headers = bearer(token);
    headers.setContentType(MediaType.APPLICATION_JSON);
    return headers;
  }
}
