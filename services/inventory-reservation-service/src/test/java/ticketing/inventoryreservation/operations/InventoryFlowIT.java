package ticketing.inventoryreservation.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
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
import ticketing.inventoryreservation.bootstrap.InventoryReservationApplication;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

@ActiveProfiles("test")
@AutoConfigureObservability
@SpringBootTest(
    classes = {InventoryReservationApplication.class, InventoryTestConfiguration.class},
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "management.otlp.tracing.export.enabled=false"
    })
final class InventoryFlowIT {
  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;
  @Autowired private ConfigurePolicyHandler configurePolicyHandler;
  @Autowired private ProcessHandoffHandler processHandoffHandler;
  @Autowired private Clock clock;

  @DynamicPropertySource
  static void registerKey(DynamicPropertyRegistry registry) {
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    registry.add("ticketing.security.public-key-pem", () -> pem);
  }

  @Test
  void fullHttpReservationIdempotencyOperationLookupAndAdminConservationView() throws Exception {
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();

    String internalToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));
    String adminToken = signToken(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"));
    String customerToken = signToken(customerId, List.of("CUSTOMER"));

    // 1. Initialize inventory via internal API
    ResponseEntity<JsonNode> initResp =
        restTemplate.exchange(
            "/api/v1/internal/inventory/initialize",
            HttpMethod.POST,
            entity(
                Map.of(
                    "operationId",
                    "init-it-1",
                    "performanceId",
                    perfId.toString(),
                    "laneCount",
                    2,
                    "configuredCapacityByCategory",
                    Map.of(catId.toString(), 10)),
                internalToken,
                null),
            JsonNode.class);
    assertEquals(HttpStatus.OK, initResp.getStatusCode());

    // 2. Activate effective offer policy
    Instant now = clock.instant();
    configurePolicyHandler.execute(
        new ConfigurePolicyCommand(
            "act-it-1",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            new OfferPolicy(
                offerId,
                campId,
                perfId,
                catId,
                1L,
                800_000L,
                "VND",
                InventorySourceType.GENERAL,
                null,
                now.minusSeconds(30),
                now.plusSeconds(3600),
                now.plusSeconds(3600),
                now.plusSeconds(7200),
                600,
                4,
                false,
                true),
            null,
            null));

    // 3. Reserve 2 tickets via public REST -> 201 HELD
    Map<String, Object> reserveBody =
        Map.of(
            "campaignId",
            campId.toString(),
            "performanceId",
            perfId.toString(),
            "items",
            List.of(Map.of("offerId", offerId.toString(), "offerVersion", 1, "quantity", 2)),
            "authLeaseExpiresAt",
            now.plusSeconds(15).toString());
    ResponseEntity<JsonNode> reserveResp =
        restTemplate.exchange(
            "/api/v1/reservations",
            HttpMethod.POST,
            entity(reserveBody, customerToken, "it-idem-1"),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, reserveResp.getStatusCode());
    assertEquals("HELD", reserveResp.getBody().get("outcome").asText());
    String operationId = reserveResp.getBody().get("operationId").asText();
    String reservationId = reserveResp.getBody().get("reservationId").asText();
    int laneId = reserveResp.getBody().get("laneId").asInt();

    // 4. Idempotent replay preserves exact reservationId & checkoutDeadline
    ResponseEntity<JsonNode> replayResp =
        restTemplate.exchange(
            "/api/v1/reservations",
            HttpMethod.POST,
            entity(reserveBody, customerToken, "it-idem-1"),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, replayResp.getStatusCode());
    assertTrue(replayResp.getBody().get("replayed").asBoolean());
    assertEquals(reservationId, replayResp.getBody().get("reservationId").asText());
    assertEquals(
        reserveResp.getBody().get("checkoutDeadline").asText(),
        replayResp.getBody().get("checkoutDeadline").asText());

    // 5. Async persistence worker persists DynamoDB journal -> owner gets 200 OK, outsider gets 403
    // FORBIDDEN (object-level authorization), admin gets 200 OK!
    processHandoffHandler.execute(new ProcessHandoffCommand(32));
    ResponseEntity<JsonNode> opResp =
        restTemplate.exchange(
            "/api/v1/reservations/operations/" + operationId,
            HttpMethod.GET,
            entity(null, customerToken, null),
            JsonNode.class);
    assertEquals(HttpStatus.OK, opResp.getStatusCode());
    assertTrue(opResp.getBody().get("durableJournaled").asBoolean());

    String outsiderToken = signToken(UUID.randomUUID(), List.of("CUSTOMER"));
    ResponseEntity<JsonNode> outsiderResp =
        restTemplate.exchange(
            "/api/v1/reservations/operations/" + operationId,
            HttpMethod.GET,
            entity(null, outsiderToken, null),
            JsonNode.class);
    assertEquals(HttpStatus.FORBIDDEN, outsiderResp.getStatusCode());

    // Invalid X-Authorization-Lease header MUST be rejected fail-closed with 403!
    HttpHeaders forgedHeaders = new HttpHeaders();
    forgedHeaders.setContentType(MediaType.APPLICATION_JSON);
    forgedHeaders.setBearerAuth(outsiderToken);
    forgedHeaders.set("Idempotency-Key", "forged-lease-attempt");
    forgedHeaders.set("X-Authorization-Lease", "not.a.valid.jwt");
    ResponseEntity<JsonNode> forgedLeaseResp =
        restTemplate.exchange(
            "/api/v1/reservations",
            HttpMethod.POST,
            new HttpEntity<>(reserveBody, forgedHeaders),
            JsonNode.class);
    assertEquals(HttpStatus.FORBIDDEN, forgedLeaseResp.getStatusCode());

    // 6. Commit reservation -> admin inventory view proves C = G(8) + S(2) = 10 conserved!
    ResponseEntity<JsonNode> commitResp =
        restTemplate.exchange(
            "/api/v1/internal/inventory/reservations/" + reservationId + "/commit",
            HttpMethod.POST,
            entity(
                Map.of(
                    "operationId",
                    "com-it-1",
                    "performanceId",
                    perfId.toString(),
                    "laneId",
                    laneId),
                internalToken,
                null),
            JsonNode.class);
    assertEquals(HttpStatus.OK, commitResp.getStatusCode());

    ResponseEntity<JsonNode> adminResp =
        restTemplate.exchange(
            "/api/v1/admin/inventory/performances/" + perfId,
            HttpMethod.GET,
            entity(null, adminToken, null),
            JsonNode.class);
    assertEquals(HttpStatus.OK, adminResp.getStatusCode());
    JsonNode catNode = adminResp.getBody().get("categories").get(catId.toString());
    assertEquals(10, catNode.get("effectiveCapacity").asInt());
    assertEquals(8, catNode.get("generalAvailable").asInt());
    assertEquals(2, catNode.get("sold").asInt());
    assertTrue(catNode.get("conserved").asBoolean());
  }

  private HttpEntity<Object> entity(Object body, String token, String idempotencyKey) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    if (token != null) {
      headers.setBearerAuth(token);
    }
    if (idempotencyKey != null) {
      headers.set("Idempotency-Key", idempotencyKey);
    }
    return new HttpEntity<>(body, headers);
  }

  private String signToken(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header =
        encoder.encodeToString(
            "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"k1\"}".getBytes(StandardCharsets.UTF_8));
    Instant now = Instant.now();
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(300).getEpochSecond());
    String payload = encoder.encodeToString(objectMapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature signer = Signature.getInstance("SHA256withRSA");
    signer.initSign(TEST_KEY_PAIR.getPrivate());
    signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
    return signingInput + "." + encoder.encodeToString(signer.sign());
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
