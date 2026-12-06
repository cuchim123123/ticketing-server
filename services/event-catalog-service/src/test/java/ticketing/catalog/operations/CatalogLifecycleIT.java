package ticketing.catalog.operations;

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
import ticketing.catalog.bootstrap.EventCatalogApplication;
import ticketing.catalog.modules.performance.application.models.OutboxEntrySummary;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = EventCatalogApplication.class,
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
final class CatalogLifecycleIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @DynamicPropertySource
  static void registerPublicKeyOnly(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    String pubBase64 = Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded());
    registry.add(
        "ticketing.security.public-key-pem",
        () -> "-----BEGIN PUBLIC KEY-----\n" + pubBase64 + "\n-----END PUBLIC KEY-----");
  }

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;
  @Autowired private PerformanceLifecyclePort lifecyclePort;

  @Test
  void enforcesPublicationBarrierRescheduleAndFiveParticipantCancellationBarrierCv15()
      throws Exception {
    String adminToken = signRs256Token(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"));
    String serviceToken = signRs256Token(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));

    UUID venueId =
        UUID.fromString(
            restTemplate
                .exchange(
                    "/api/v1/admin/venues",
                    HttpMethod.POST,
                    jsonEntity(
                        Map.of(
                            "name", "Lifecycle Arena",
                            "address", "District 7",
                            "timezone", "Asia/Ho_Chi_Minh"),
                        adminToken),
                    JsonNode.class)
                .getBody()
                .get("venueId")
                .asText());

    UUID eventId =
        UUID.fromString(
            restTemplate
                .exchange(
                    "/api/v1/admin/events",
                    HttpMethod.POST,
                    jsonEntity(
                        Map.of(
                            "slug",
                                "lifecycle-fest-" + UUID.randomUUID().toString().substring(0, 8),
                            "title", "Lifecycle Fest",
                            "description", "Enterprise GA concert"),
                        adminToken),
                    JsonNode.class)
                .getBody()
                .get("eventId")
                .asText());

    Instant startsAt = Instant.now().plusSeconds(86_400L * 10L);
    Instant endsAt = startsAt.plusSeconds(10_800L);
    UUID performanceId =
        UUID.fromString(
            restTemplate
                .exchange(
                    "/api/v1/admin/events/" + eventId + "/performances",
                    HttpMethod.POST,
                    jsonEntity(
                        Map.of(
                            "venueId",
                            venueId,
                            "startsAt",
                            startsAt,
                            "endsAt",
                            endsAt,
                            "lastSellableAt",
                            startsAt.minusSeconds(3600L),
                            "checkInOpensAt",
                            startsAt.minusSeconds(7200L),
                            "checkInClosesAt",
                            endsAt.minusSeconds(1800L),
                            "cancellationEnabled",
                            true,
                            "cancellationDeadline",
                            startsAt.minusSeconds(14_400L)),
                        adminToken),
                    JsonNode.class)
                .getBody()
                .get("performanceId")
                .asText());

    // Publishing without categories MUST fail!
    ResponseEntity<String> emptyPublish =
        restTemplate.exchange(
            "/api/v1/admin/performances/" + performanceId + "/publish",
            HttpMethod.POST,
            jsonEntity(Map.of(), adminToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, emptyPublish.getStatusCode());

    UUID categoryId =
        UUID.fromString(
            restTemplate
                .exchange(
                    "/api/v1/admin/performances/" + performanceId + "/ticket-categories",
                    HttpMethod.POST,
                    jsonEntity(
                        Map.of("code", "GA-STD", "name", "GA Standing", "configuredCapacity", 5000),
                        adminToken),
                    JsonNode.class)
                .getBody()
                .get("categoryId")
                .asText());

    // 1. Publish transitions DRAFT -> PUBLISHING and writes InitializeInventory SQS outbox
    ResponseEntity<JsonNode> publishResp =
        restTemplate.exchange(
            "/api/v1/admin/performances/" + performanceId + "/publish",
            HttpMethod.POST,
            jsonEntity(Map.of("operationId", UUID.randomUUID()), adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.ACCEPTED, publishResp.getStatusCode());
    assertEquals("PUBLISHING", publishResp.getBody().get("status").asText());

    // Target is NOT yet valid while PUBLISHING
    ResponseEntity<JsonNode> preAckValidate =
        restTemplate.exchange(
            "/api/v1/internal/performances/"
                + performanceId
                + "/categories/"
                + categoryId
                + "/validate",
            HttpMethod.GET,
            new HttpEntity<>(bearerHeaders(serviceToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, preAckValidate.getStatusCode());
    assertFalse(preAckValidate.getBody().get("valid").asBoolean());

    // 2. Publication requires BOTH Inventory AND Ticketing ACKs before transitioning -> PUBLISHED!
    UUID pubMsgId = UUID.randomUUID();
    ResponseEntity<JsonNode> ack1 =
        restTemplate.exchange(
            "/api/v1/internal/performances/" + performanceId + "/publication-ack",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", pubMsgId,
                    "operationId", pubMsgId,
                    "producer", "inventory-reservation-service"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, ack1.getStatusCode());
    assertEquals("PUBLISHING", ack1.getBody().get("status").asText());
    assertFalse(ack1.getBody().get("duplicateDelivery").asBoolean());

    ResponseEntity<JsonNode> ackReplay =
        restTemplate.exchange(
            "/api/v1/internal/performances/" + performanceId + "/publication-ack",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", pubMsgId,
                    "operationId", pubMsgId,
                    "producer", "inventory-reservation-service"),
                serviceToken),
            JsonNode.class);
    assertTrue(ackReplay.getBody().get("duplicateDelivery").asBoolean());

    UUID tickPubMsgId = UUID.randomUUID();
    ResponseEntity<JsonNode> ack2 =
        restTemplate.exchange(
            "/api/v1/internal/performances/" + performanceId + "/publication-ack",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", tickPubMsgId,
                    "operationId", pubMsgId,
                    "producer", "ticketing-service"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, ack2.getStatusCode());
    assertEquals("PUBLISHED", ack2.getBody().get("status").asText());
    assertFalse(ack2.getBody().get("duplicateDelivery").asBoolean());

    // 3. Reschedule before check-in opens succeeds and emits policy revision SQS + Kafka outbox
    Instant newStarts = startsAt.plusSeconds(86_400L);
    Instant newEnds = newStarts.plusSeconds(10_800L);
    ResponseEntity<JsonNode> resched =
        restTemplate.exchange(
            "/api/v1/admin/performances/" + performanceId + "/reschedule",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "startsAt", newStarts,
                    "endsAt", newEnds,
                    "lastSellableAt", newStarts.minusSeconds(3600L),
                    "checkInOpensAt", newStarts.minusSeconds(7200L),
                    "checkInClosesAt", newEnds.minusSeconds(1800L),
                    "cancellationEnabled", true,
                    "cancellationDeadline", newStarts.minusSeconds(14_400L)),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, resched.getStatusCode());
    assertEquals("PUBLISHED", resched.getBody().get("status").asText());

    // 4. CV-15: Initiate cancellation -> CANCELLATION_PENDING (5 barrier commands enqueued)
    ResponseEntity<JsonNode> cancelInit =
        restTemplate.exchange(
            "/api/v1/admin/performances/" + performanceId + "/cancel",
            HttpMethod.POST,
            jsonEntity(Map.of("reason", "WEATHER_EMERGENCY"), adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.ACCEPTED, cancelInit.getStatusCode());
    assertEquals("CANCELLATION_PENDING", cancelInit.getBody().get("status").asText());
    assertFalse(cancelInit.getBody().get("cancellationEffective").asBoolean());

    List<String> participants =
        List.of("ADMISSION", "INVENTORY", "PAYMENT", "TICKETING", "CAMPAIGN");
    for (int i = 0; i < participants.size(); i++) {
      String p = participants.get(i);
      int sealed = "INVENTORY".equals(p) ? 17 : 0;
      ResponseEntity<JsonNode> barrierResp =
          restTemplate.exchange(
              "/api/v1/internal/performances/" + performanceId + "/cancellation-barrier-ack",
              HttpMethod.POST,
              jsonEntity(
                  Map.of(
                      "participant", p,
                      "messageId", UUID.randomUUID(),
                      "sealedReservationCount", sealed),
                  serviceToken),
              JsonNode.class);
      assertEquals(HttpStatus.OK, barrierResp.getStatusCode());
      if (i < participants.size() - 1) {
        assertEquals("CANCELLATION_PENDING", barrierResp.getBody().get("status").asText());
        assertFalse(barrierResp.getBody().get("cancellationEffective").asBoolean());
      } else {
        assertEquals("CANCELLED", barrierResp.getBody().get("status").asText());
        assertTrue(barrierResp.getBody().get("cancellationEffective").asBoolean());
        assertFalse(barrierResp.getBody().get("financialResolutionComplete").asBoolean());
        assertEquals(17, barrierResp.getBody().get("sealedReservationCount").asInt());
      }
    }

    List<OutboxEntrySummary> outbox = lifecyclePort.listOutboxEventsForAggregate(performanceId);
    assertTrue(
        outbox.stream().anyMatch(e -> "InitializeInventory".equals(e.eventType())),
        "Missing InitializeInventory outbox command");
    assertTrue(
        outbox.stream().anyMatch(e -> "PerformancePublished".equals(e.eventType())),
        "Missing PerformancePublished Kafka event");
    assertTrue(
        outbox.stream().anyMatch(e -> "StartOrganizerCancellationRefunds".equals(e.eventType())),
        "Missing StartOrganizerCancellationRefunds SQS command to booking");
    assertTrue(
        outbox.stream().anyMatch(e -> "PerformanceCancelled".equals(e.eventType())),
        "Missing PerformanceCancelled Kafka event");
  }

  private HttpHeaders bearerHeaders(String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setBearerAuth(token);
    return headers;
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    headers.setBearerAuth(token);
    return new HttpEntity<>(body, headers);
  }

  private String signRs256Token(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
    String header =
        enc.encodeToString("{\"alg\":\"RS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("exp", Instant.now().plusSeconds(600).getEpochSecond());
    String payload = enc.encodeToString(objectMapper.writeValueAsBytes(claims));
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(TEST_KEY_PAIR.getPrivate());
    sig.update((header + "." + payload).getBytes(StandardCharsets.US_ASCII));
    return header + "." + payload + "." + enc.encodeToString(sig.sign());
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
}
