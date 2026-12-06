package ticketing.campaign.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import ticketing.campaign.modules.campaign.application.models.CampaignOutboxSummary;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;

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
final class CampaignLifecycleIT {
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
  @Autowired private CampaignLifecyclePort lifecyclePort;

  @Test
  void enforcesActivationBarriersAllocationGuardAndTerminalEarlyCloseCv05Cv06Cv20()
      throws Exception {
    UUID eventId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();

    String adminToken = signToken(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"));
    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));

    ResponseEntity<JsonNode> created =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/campaigns",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "name", "Flash Sale Controlled",
                    "visibility", "PUBLIC",
                    "eligibleCustomerGroupIds", List.of(),
                    "startsAt", "2026-12-10T10:00:00Z",
                    "endsAt", "2026-12-12T10:00:00Z",
                    "admissionMode", "CONTROLLED",
                    "queueOrderPolicy", "RANDOMIZED_PREQUEUE_THEN_FIFO",
                    "prequeueOpensAt", "2026-12-10T09:30:00Z",
                    "permitTtlSeconds", 120,
                    "customerLimit", 4),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, created.getStatusCode());
    UUID campaignId = UUID.fromString(created.getBody().get("campaign").get("campaignId").asText());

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
                    1500000L,
                    "currency",
                    "VND",
                    "inventorySourceType",
                    "DEDICATED",
                    "requestedAllocationQuantity",
                    500,
                    "quantityCap",
                    400),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, offerResp.getStatusCode());
    UUID offerId = UUID.fromString(offerResp.getBody().get("offer").get("offerId").asText());

    // 1. Activate transitions DRAFT -> ACTIVATING and waits for BOTH INVENTORY + ADMISSION
    ResponseEntity<JsonNode> activateResp =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/activate",
            HttpMethod.POST,
            jsonEntity(Map.of(), adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.ACCEPTED, activateResp.getStatusCode());
    assertEquals("ACTIVATING", activateResp.getBody().get("status").asText());
    long activeRevision = activateResp.getBody().get("revision").asLong();

    // Only INVENTORY ack -> still ACTIVATING!
    UUID invAckMsg = UUID.randomUUID();
    ResponseEntity<JsonNode> invAck =
        restTemplate.exchange(
            "/api/v1/internal/campaigns/" + campaignId + "/activation-ack",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "revision", activeRevision,
                    "participant", "INVENTORY",
                    "messageId", invAckMsg),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, invAck.getStatusCode());
    assertEquals("ACTIVATING", invAck.getBody().get("status").asText());
    assertFalse(invAck.getBody().get("duplicateDelivery").asBoolean());

    // Duplicate delivery deduped!
    ResponseEntity<JsonNode> invAckDup =
        restTemplate.exchange(
            "/api/v1/internal/campaigns/" + campaignId + "/activation-ack",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "revision", activeRevision,
                    "participant", "INVENTORY",
                    "messageId", invAckMsg),
                serviceToken),
            JsonNode.class);
    assertTrue(invAckDup.getBody().get("duplicateDelivery").asBoolean());

    // ADMISSION ack completes barrier -> ACTIVE!
    ResponseEntity<JsonNode> admAck =
        restTemplate.exchange(
            "/api/v1/internal/campaigns/" + campaignId + "/activation-ack",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "revision",
                    activeRevision,
                    "participant",
                    "ADMISSION",
                    "messageId",
                    UUID.randomUUID()),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, admAck.getStatusCode());
    assertEquals("ACTIVE", admAck.getBody().get("status").asText());

    // 2. Adjusting allocation below chargeableConsumption (held+sold=150) MUST be rejected!
    ResponseEntity<String> invalidAdjust =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/offers/" + offerId + "/allocation",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "requestedAllocationQuantity", 100,
                    "quantityCap", 100,
                    "chargeableConsumption", 150),
                adminToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, invalidAdjust.getStatusCode());

    // Valid adjustment >= chargeableConsumption succeeds!
    ResponseEntity<JsonNode> validAdjust =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/offers/" + offerId + "/allocation",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "requestedAllocationQuantity", 300,
                    "quantityCap", 250,
                    "chargeableConsumption", 150),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, validAdjust.getStatusCode());
    assertEquals(300, validAdjust.getBody().get("requestedAllocationQuantity").asInt());

    // 3. CV-05/06/20: Early close transitions to terminal CLOSED & reclaims only uncommitted stock
    ResponseEntity<JsonNode> closedResp =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/close",
            HttpMethod.POST,
            jsonEntity(Map.of("reason", "SOLD_OUT_EARLY_CLOSE"), adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, closedResp.getStatusCode());
    assertEquals("CLOSED", closedResp.getBody().get("status").asText());
    assertTrue(closedResp.getBody().get("terminalClosed").asBoolean());

    // Attempting to reopen CLOSED campaign MUST be rejected!
    ResponseEntity<String> reopenResp =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/activate",
            HttpMethod.POST,
            jsonEntity(Map.of(), adminToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, reopenResp.getStatusCode());

    List<CampaignOutboxSummary> outbox = lifecyclePort.listOutboxEventsForAggregate(campaignId);
    assertTrue(
        outbox.stream()
            .anyMatch(
                e ->
                    "PrepareCampaignAllocation".equals(e.eventType())
                        && e.payloadJson().contains("\"visibility\":\"PUBLIC\"")
                        && e.payloadJson().contains("\"eligibleCustomerGroupIds\":[]")));
    assertTrue(outbox.stream().anyMatch(e -> "PrepareWaitingRoom".equals(e.eventType())));
    assertTrue(outbox.stream().anyMatch(e -> "CampaignActivated".equals(e.eventType())));
    assertTrue(
        outbox.stream()
            .anyMatch(
                e ->
                    "AdjustCampaignAllocation".equals(e.eventType())
                        && e.payloadJson().contains("\"offers\":[")));
    assertTrue(outbox.stream().anyMatch(e -> "CloseCampaignAllocation".equals(e.eventType())));
    assertTrue(outbox.stream().anyMatch(e -> "CloseWaitingRoom".equals(e.eventType())));
    assertTrue(outbox.stream().anyMatch(e -> "CampaignClosed".equals(e.eventType())));
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    headers.setBearerAuth(token);
    return new HttpEntity<>(body, headers);
  }

  private String signToken(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
    String header =
        enc.encodeToString("{\"alg\":\"RS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("groups", List.of());
    claims.put("exp", Instant.now().plusSeconds(600).getEpochSecond());
    String payload = enc.encodeToString(objectMapper.writeValueAsBytes(claims));
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(TEST_KEY_PAIR.getPrivate());
    sig.update((header + "." + payload).getBytes(StandardCharsets.US_ASCII));
    return header + "." + payload + "." + enc.encodeToString(sig.sign());
  }
}
