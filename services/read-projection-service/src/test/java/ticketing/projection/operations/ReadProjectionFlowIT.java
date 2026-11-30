package ticketing.projection.operations;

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
import ticketing.projection.bootstrap.ReadProjectionApplication;

@ActiveProfiles("test")
@SpringBootTest(
    classes = ReadProjectionApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.audience=ticketing-api"
    })
@AutoConfigureObservability
final class ReadProjectionFlowIT {
  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @DynamicPropertySource
  static void registerPublicKey(DynamicPropertyRegistry registry) {
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    registry.add("ticketing.security.public-key-pem", () -> pem);
  }

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void enforcesPrivacyBarrierAvailabilityFormulaShadowRebuildAndBearerOnlySseO11Sec004()
      throws Exception {
    UUID customerId = UUID.randomUUID();
    UUID otherCustomer = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID campaignId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID bookingId = UUID.randomUUID();

    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));
    String customerToken = signToken(customerId, List.of("CUSTOMER"));
    String otherToken = signToken(otherCustomer, List.of("CUSTOMER"));

    // 1. Apply catalog + PUBLIC campaign -> visible on public snapshot
    restTemplate.exchange(
        "/api/v1/internal/projections/events/catalog",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "eventId",
                UUID.randomUUID(),
                "sourceEventId",
                eventId,
                "slug",
                "saigon-night",
                "title",
                "Saigon Night Live",
                "status",
                "PUBLISHED",
                "sourceVersion",
                1L),
            serviceToken),
        JsonNode.class);

    restTemplate.exchange(
        "/api/v1/internal/projections/events/campaign",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "eventId",
                UUID.randomUUID(),
                "campaignId",
                campaignId,
                "catalogEventId",
                eventId,
                "name",
                "General Drop",
                "visibility",
                "PUBLIC",
                "status",
                "ACTIVE",
                "revision",
                1L),
            serviceToken),
        JsonNode.class);

    ResponseEntity<JsonNode> pubBefore =
        restTemplate.getForEntity("/api/v1/public/catalog-snapshot", JsonNode.class);
    assertEquals(HttpStatus.OK, pubBefore.getStatusCode());
    assertEquals(1, pubBefore.getBody().get("publicCampaigns").size());

    // 2. O-11: PUBLIC -> RESTRICTED privacy barrier purges public visibility & blocks delayed
    // PUBLIC!
    ResponseEntity<JsonNode> restricted =
        restTemplate.exchange(
            "/api/v1/internal/projections/events/campaign",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "eventId",
                    UUID.randomUUID(),
                    "campaignId",
                    campaignId,
                    "catalogEventId",
                    eventId,
                    "name",
                    "VIP Only",
                    "visibility",
                    "RESTRICTED",
                    "status",
                    "ACTIVE",
                    "revision",
                    2L),
                serviceToken),
            JsonNode.class);
    assertTrue(restricted.getBody().get("privacyPurged").asBoolean());

    // Delayed older PUBLIC revision 1 MUST NOT resurrect campaign!
    ResponseEntity<JsonNode> delayedPublic =
        restTemplate.exchange(
            "/api/v1/internal/projections/events/campaign",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "eventId",
                    UUID.randomUUID(),
                    "campaignId",
                    campaignId,
                    "catalogEventId",
                    eventId,
                    "name",
                    "Stale Public",
                    "visibility",
                    "PUBLIC",
                    "status",
                    "ACTIVE",
                    "revision",
                    1L),
                serviceToken),
            JsonNode.class);
    assertFalse(delayedPublic.getBody().get("applied").asBoolean());
    assertTrue(delayedPublic.getBody().get("staleOrBlocked").asBoolean());

    ResponseEntity<JsonNode> pubAfter =
        restTemplate.getForEntity("/api/v1/public/catalog-snapshot", JsonNode.class);
    assertEquals(0, pubAfter.getBody().get("publicCampaigns").size());

    // 3. Per-offer availability sum_lanes min(stock, quota)
    ResponseEntity<JsonNode> availResp =
        restTemplate.exchange(
            "/api/v1/internal/projections/events/availability",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "eventId",
                    UUID.randomUUID(),
                    "performanceId",
                    perfId,
                    "offerId",
                    offerId,
                    "categoryId",
                    UUID.randomUUID(),
                    "inventorySourceType",
                    "GENERAL",
                    "sourceVersion",
                    3L,
                    "lanes",
                    List.of(
                        Map.of(
                            "laneId", 0,
                            "availableSourceStock", 50,
                            "remainingOfferQuota", 20),
                        Map.of(
                            "laneId", 1,
                            "availableSourceStock", 15,
                            "remainingOfferQuota", 30))),
                serviceToken),
            JsonNode.class);
    assertEquals(35, availResp.getBody().get("computedAvailableQuantity").asInt());

    // 4. Shadow-generation rebuild with concurrent PUBLIC -> RESTRICTED transition!
    UUID shadowCamp = UUID.randomUUID();
    ResponseEntity<JsonNode> rebuild =
        restTemplate.exchange(
            "/api/v1/internal/projections/rebuild",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "baselineEvents",
                        List.of(
                            Map.of(
                                "eventId",
                                eventId,
                                "slug",
                                "saigon-night",
                                "title",
                                "Saigon Night Live",
                                "status",
                                "PUBLISHED",
                                "sourceVersion",
                                2L,
                                "updatedAt",
                                Instant.now().toString())),
                    "baselineCampaigns",
                        List.of(
                            Map.of(
                                "campaignId",
                                shadowCamp,
                                "eventId",
                                eventId,
                                "name",
                                "Initially Public",
                                "visibility",
                                "PUBLIC",
                                "status",
                                "ACTIVE",
                                "revision",
                                1L,
                                "updatedAt",
                                Instant.now().toString())),
                    "concurrentDeltaCampaigns",
                        List.of(
                            Map.of(
                                "campaignId",
                                shadowCamp,
                                "eventId",
                                eventId,
                                "name",
                                "Flipped Restricted Mid-Rebuild",
                                "visibility",
                                "RESTRICTED",
                                "status",
                                "ACTIVE",
                                "revision",
                                2L,
                                "updatedAt",
                                Instant.now().toString()))),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, rebuild.getStatusCode());
    assertEquals(2L, rebuild.getBody().get("newActiveGeneration").asLong());
    assertEquals(0, rebuild.getBody().get("publicCampaignCount").asInt());
    assertEquals(1, rebuild.getBody().get("privacyPurgedCount").asInt());

    // 5. Private authenticated SSE: reject ?token= query param (SEC-004), reject non-owner, replay
    // cursor!
    restTemplate.exchange(
        "/api/v1/internal/projections/events/booking",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "eventId", UUID.randomUUID(),
                "bookingId", bookingId,
                "customerId", customerId,
                "bookingStatus", "CONFIRMED",
                "paymentStatus", "COLLECTED",
                "fulfillmentStatus", "AVAILABLE",
                "sourceVersion", 1L,
                "eventType", "BookingConfirmed",
                "payloadJson", "{\"status\":\"CONFIRMED\"}"),
            serviceToken),
        JsonNode.class);

    ResponseEntity<String> queryTokenRejected =
        restTemplate.getForEntity(
            "/api/v1/bookings/" + bookingId + "/stream?token=" + customerToken, String.class);
    assertEquals(HttpStatus.BAD_REQUEST, queryTokenRejected.getStatusCode());

    ResponseEntity<String> outsiderSse =
        restTemplate.exchange(
            "/api/v1/bookings/" + bookingId + "/stream",
            HttpMethod.GET,
            authHeaders(otherToken),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, outsiderSse.getStatusCode());

    ResponseEntity<String> ownerSse =
        restTemplate.exchange(
            "/api/v1/bookings/" + bookingId + "/stream",
            HttpMethod.GET,
            authHeaders(customerToken),
            String.class);
    assertEquals(HttpStatus.OK, ownerSse.getStatusCode());
    assertTrue(ownerSse.getBody().contains("event: snapshot"));
    assertTrue(ownerSse.getBody().contains("event: BookingConfirmed"));
    assertTrue(ownerSse.getHeaders().getCacheControl().contains("no-store"));
  }

  private HttpEntity<Void> authHeaders(String token) {
    HttpHeaders h = new HttpHeaders();
    h.setBearerAuth(token);
    return new HttpEntity<>(h);
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders h = new HttpHeaders();
    h.setContentType(MediaType.APPLICATION_JSON);
    h.setBearerAuth(token);
    return new HttpEntity<>(body, h);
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
