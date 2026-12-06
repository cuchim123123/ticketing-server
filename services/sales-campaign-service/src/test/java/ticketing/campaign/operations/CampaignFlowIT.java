package ticketing.campaign.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ticketing.campaign.bootstrap.SalesCampaignApplication;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = SalesCampaignApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "spring.flyway.enabled=true",
      "spring.jpa.hibernate.ddl-auto=validate",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.audience=ticketing-api"
    })
@AutoConfigureObservability
final class CampaignFlowIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @DynamicPropertySource
  static void registerPublicKey(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    registry.add("ticketing.security.public-key-pem", () -> pem);
  }

  private static KeyPair generateRsaKeyPair() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
      gen.initialize(2048);
      return gen.generateKeyPair();
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void managesGenericCampaignsOffersAndServerSideVisibilityWithoutLeakingGroupIds()
      throws Exception {
    UUID eventId = UUID.randomUUID();
    UUID vipGroup = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();

    String adminToken = signToken(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"), List.of());
    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"), List.of());
    String eligibleCustomer =
        signToken(UUID.randomUUID(), List.of("CUSTOMER"), List.of(vipGroup.toString()));
    String outsiderCustomer = signToken(UUID.randomUUID(), List.of("CUSTOMER"), List.of());

    // Create restricted controlled-admission campaign
    ResponseEntity<JsonNode> created =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/campaigns",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "name", "Fan Club Priority Access",
                    "visibility", "RESTRICTED",
                    "eligibleCustomerGroupIds", List.of(vipGroup.toString()),
                    "startsAt", "2026-12-10T10:00:00Z",
                    "endsAt", "2026-12-12T10:00:00Z",
                    "admissionMode", "CONTROLLED",
                    "queueOrderPolicy", "RANDOMIZED_PREQUEUE_THEN_FIFO",
                    "prequeueOpensAt", "2026-12-10T09:30:00Z",
                    "permitTtlSeconds", 120,
                    "customerLimit", 2),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, created.getStatusCode());
    String campaignId = created.getBody().get("campaign").get("campaignId").asText();

    // Configure DEDICATED offer
    ResponseEntity<JsonNode> offerResp =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/offers",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId",
                    perfId.toString(),
                    "categoryId",
                    catId.toString(),
                    "priceAmount",
                    1200000L,
                    "currency",
                    "VND",
                    "inventorySourceType",
                    "DEDICATED",
                    "requestedAllocationQuantity",
                    1000,
                    "quantityCap",
                    800),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, offerResp.getStatusCode());

    // DRAFT campaign MUST NOT be visible to any customer (even eligible VIP customer)
    ResponseEntity<String> outsiderDraftGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(outsiderCustomer),
            String.class);
    assertEquals(HttpStatus.NOT_FOUND, outsiderDraftGet.getStatusCode());

    ResponseEntity<String> eligibleDraftGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(eligibleCustomer),
            String.class);
    assertEquals(HttpStatus.NOT_FOUND, eligibleDraftGet.getStatusCode());

    // Admin sees full DRAFT campaign including eligibleCustomerGroupIds
    ResponseEntity<JsonNode> adminDraftGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, adminDraftGet.getStatusCode());
    assertEquals(1, adminDraftGet.getBody().get("campaign").get("eligibleCustomerGroupIds").size());

    // Activate campaign (DRAFT -> ACTIVATING -> ACTIVE)
    ResponseEntity<JsonNode> actResp =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/activate",
            HttpMethod.POST,
            jsonEntity(Map.of(), adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.ACCEPTED, actResp.getStatusCode());
    long rev = actResp.getBody().get("revision").asLong();
    assertEquals(
        HttpStatus.OK,
        restTemplate
            .exchange(
                "/api/v1/internal/campaigns/" + campaignId + "/activation-ack",
                HttpMethod.POST,
                jsonEntity(
                    Map.of(
                        "revision",
                        rev,
                        "participant",
                        "INVENTORY",
                        "messageId",
                        UUID.randomUUID()),
                    serviceToken),
                JsonNode.class)
            .getStatusCode());
    assertEquals(
        HttpStatus.OK,
        restTemplate
            .exchange(
                "/api/v1/internal/campaigns/" + campaignId + "/activation-ack",
                HttpMethod.POST,
                jsonEntity(
                    Map.of(
                        "revision",
                        rev,
                        "participant",
                        "ADMISSION",
                        "messageId",
                        UUID.randomUUID()),
                    serviceToken),
                JsonNode.class)
            .getStatusCode());

    // Outsider STILL cannot see ACTIVE restricted campaign (returns 404)
    ResponseEntity<String> outsiderGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(outsiderCustomer),
            String.class);
    assertEquals(HttpStatus.NOT_FOUND, outsiderGet.getStatusCode());

    // Eligible customer sees ACTIVE campaign, but private group IDs are redacted (null)
    ResponseEntity<JsonNode> eligibleGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(eligibleCustomer),
            JsonNode.class);
    assertEquals(HttpStatus.OK, eligibleGet.getStatusCode());
    assertTrue(eligibleGet.getBody().get("campaign").get("eligibleCustomerGroupIds").isNull());
    assertEquals(1, eligibleGet.getBody().get("campaign").get("offers").size());

    // Admin sees full ACTIVE campaign including eligibleCustomerGroupIds
    ResponseEntity<JsonNode> adminGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, adminGet.getStatusCode());
    assertEquals(1, adminGet.getBody().get("campaign").get("eligibleCustomerGroupIds").size());

    // Duplicate Authorization headers rejected with 401
    HttpHeaders dupHeaders = new HttpHeaders();
    dupHeaders.add("Authorization", "Bearer " + eligibleCustomer);
    dupHeaders.add("Authorization", "Bearer " + adminToken);
    ResponseEntity<String> dupResp =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            new HttpEntity<>(dupHeaders),
            String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupResp.getStatusCode());
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    if (token != null) {
      headers.setBearerAuth(token);
    }
    return new HttpEntity<>(body, headers);
  }

  private HttpEntity<Void> authOnly(String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setBearerAuth(token);
    return new HttpEntity<>(headers);
  }

  private String signToken(UUID userId, List<String> roles, List<String> groups) throws Exception {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header =
        encoder.encodeToString(
            "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"test-kid\"}"
                .getBytes(StandardCharsets.UTF_8));
    Instant now = Instant.now();
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("groups", groups);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(3600).getEpochSecond());
    String payload = encoder.encodeToString(objectMapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature signer = Signature.getInstance("SHA256withRSA");
    signer.initSign(TEST_KEY_PAIR.getPrivate());
    signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
    String sig = encoder.encodeToString(signer.sign());
    return signingInput + "." + sig;
  }
}
