package ticketing.identity.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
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
import ticketing.identity.bootstrap.IdentityApplication;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleCommand;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleHandler;

@SpringBootTest(
    classes = IdentityApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "management.server.port=0",
      "spring.datasource.url=jdbc:h2:mem:identity_it;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
      "spring.datasource.driver-class-name=org.h2.Driver",
      "spring.datasource.username=sa",
      "spring.datasource.password=",
      "spring.flyway.enabled=false",
      "spring.jpa.hibernate.ddl-auto=validate",
      "spring.sql.init.mode=always",
      "spring.sql.init.schema-locations=classpath:h2-init-identity.sql",
      "management.otlp.tracing.export.enabled=false"
    })
final class IdentityFlowIT {

  @LocalServerPort private int port;
  @LocalManagementPort private int managementPort;
  @Autowired private TestRestTemplate restTemplate;
  @Autowired private AssignRoleHandler assignRoleHandler;
  @Autowired private JdbcTemplate jdbcTemplate;

  @Test
  void executesRegistrationAuthRotationRbacAndGroupMembershipFlows() {
    String base = "http://127.0.0.1:" + port + "/api/v1";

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

    var dupResponse =
        restTemplate.postForEntity(
            base + "/auth/register",
            Map.of(
                "email", "alice@ticketing.io",
                "displayName", "Duplicate",
                "password", "StrongPass!2026"),
            JsonNode.class);
    assertEquals(HttpStatus.CONFLICT, dupResponse.getStatusCode());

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

    var refreshed =
        restTemplate.postForEntity(
            base + "/auth/refresh", Map.of("refreshToken", refreshToken), JsonNode.class);
    assertEquals(HttpStatus.OK, refreshed.getStatusCode());
    assertNotNull(refreshed.getBody());
    String rotatedRefresh = refreshed.getBody().get("refreshToken").asText();
    assertNotEquals(refreshToken, rotatedRefresh);
    var replayOld =
        restTemplate.postForEntity(
            base + "/auth/refresh", Map.of("refreshToken", refreshToken), JsonNode.class);
    assertEquals(HttpStatus.UNAUTHORIZED, replayOld.getStatusCode());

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

    Long eligibilityVersion =
        jdbcTemplate.queryForObject(
            "SELECT eligibility_version FROM users WHERE id = ?", Long.class, userId);
    assertNotNull(eligibilityVersion);
    assertTrue(eligibilityVersion >= 3L);
    Integer outboxCount =
        jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_events", Integer.class);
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
