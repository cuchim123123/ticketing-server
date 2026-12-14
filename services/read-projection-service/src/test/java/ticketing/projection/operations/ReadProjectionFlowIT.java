package ticketing.projection.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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
import org.springframework.boot.test.web.server.LocalServerPort;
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
    classes = {ReadProjectionApplication.class, ReadProjectionTestConfiguration.class},
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.audience=ticketing-api",
      "ticketing.projection.sse-heartbeat-interval-ms=500",
      "ticketing.projection.sse-session-timeout-ms=10000"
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

  @LocalServerPort private int localPort;
  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void enforcesPrivacyBarrierAvailabilityShadowRebuildPreservationAndContinuousSseO11Sec004()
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

    // 1. Apply catalog + PUBLIC campaign -> visible on public snapshot with dynamic content ETag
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
    String etagBefore = pubBefore.getHeaders().getETag();

    // 2. O-11: PUBLIC -> RESTRICTED privacy barrier purges public visibility & changes ETag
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
    assertNotEquals(etagBefore, pubAfter.getHeaders().getETag());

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

    // 4. Seed a booking projection BEFORE shadow rebuild to prove shadow rebuild preserves BOTH
    // availability and booking collections across generation cutover!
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
                "fulfillmentStatus", "PENDING",
                "sourceVersion", 1L,
                "eventType", "BookingConfirmed",
                "payloadJson", "{\"status\":\"CONFIRMED\"}"),
            serviceToken),
        JsonNode.class);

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

    // Availability MUST survive shadow rebuild cutover!
    ResponseEntity<JsonNode> availAfterRebuild =
        restTemplate.getForEntity(
            "/api/v1/public/performances/" + perfId + "/availability", JsonNode.class);
    assertEquals(HttpStatus.OK, availAfterRebuild.getStatusCode());
    assertEquals(1, availAfterRebuild.getBody().get("offers").size());
    assertEquals(
        35, availAfterRebuild.getBody().get("offers").get(0).get("availableQuantity").asInt());

    // 5. Private authenticated continuous SSE: reject ?token= (SEC-004), reject duplicate auth
    // (401), reject non-owner (403), stream live pushed events over an open connection, and
    // reconnect with Last-Event-ID without duplicating earlier events!
    ResponseEntity<String> queryTokenRejected =
        restTemplate.getForEntity(
            "/api/v1/bookings/" + bookingId + "/stream?token=" + customerToken, String.class);
    assertEquals(HttpStatus.BAD_REQUEST, queryTokenRejected.getStatusCode());

    HttpHeaders dupAuth = new HttpHeaders();
    dupAuth.add("Authorization", "Bearer " + customerToken);
    dupAuth.add("Authorization", "Bearer " + customerToken);
    ResponseEntity<String> dupResp =
        restTemplate.exchange(
            "/api/v1/bookings/" + bookingId + "/stream",
            HttpMethod.GET,
            new HttpEntity<>(dupAuth),
            String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupResp.getStatusCode());

    ResponseEntity<String> outsiderSse =
        restTemplate.exchange(
            "/api/v1/bookings/" + bookingId + "/stream",
            HttpMethod.GET,
            authHeaders(otherToken),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, outsiderSse.getStatusCode());

    // Open a continuous streaming HTTP/1.1 SSE connection via java.net.http.HttpClient
    HttpClient sseClient =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    HttpRequest sseReq =
        HttpRequest.newBuilder(
                URI.create(
                    "http://127.0.0.1:" + localPort + "/api/v1/bookings/" + bookingId + "/stream"))
            .header("Authorization", "Bearer " + customerToken)
            .GET()
            .build();
    HttpResponse<InputStream> sseResp =
        sseClient.send(sseReq, HttpResponse.BodyHandlers.ofInputStream());
    assertEquals(200, sseResp.statusCode());
    assertTrue(sseResp.headers().firstValue("Cache-Control").orElse("").contains("no-store"));

    List<String> receivedLines = new ArrayList<>();
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(sseResp.body(), StandardCharsets.UTF_8))) {
      // Read initial snapshot + connected marker from open stream
      String line;
      while ((line = reader.readLine()) != null) {
        receivedLines.add(line);
        if (line.equals(": connected")) {
          break;
        }
      }
      assertTrue(
          receivedLines.stream().anyMatch(l -> l.equals("event: snapshot")),
          "Initial snapshot event must be delivered immediately");
      assertTrue(
          receivedLines.stream().anyMatch(l -> l.equals("id: 1")),
          "Initial snapshot event must carry watermark id: 1");
      assertFalse(
          receivedLines.stream().anyMatch(l -> l.equals("event: BookingConfirmed")),
          "AUD-26: Initial snapshot already includes seq 1; must NOT duplicate seq 1 replay");

      // While the SSE stream remains OPEN, push a brand-new booking update (seq 2)!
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
                  "sourceVersion", 2L,
                  "eventType", "BookingTicketsAvailable",
                  "payloadJson", "{\"fulfillmentStatus\":\"AVAILABLE\"}"),
              serviceToken),
          JsonNode.class);

      boolean gotLivePush = false;
      while ((line = reader.readLine()) != null) {
        receivedLines.add(line);
        if (line.equals("event: BookingTicketsAvailable")) {
          gotLivePush = true;
          break;
        }
      }
      assertTrue(
          gotLivePush, "Continuous SSE MUST push live BookingTicketsAvailable over open stream");
    }

    // Reconnect with Last-Event-ID: 1 -> replays ONLY seq 2 without duplicating seq 1!
    HttpRequest replayReq =
        HttpRequest.newBuilder(
                URI.create(
                    "http://127.0.0.1:" + localPort + "/api/v1/bookings/" + bookingId + "/stream"))
            .header("Authorization", "Bearer " + customerToken)
            .header("Last-Event-ID", "1")
            .GET()
            .build();
    HttpResponse<InputStream> replayResp =
        sseClient.send(replayReq, HttpResponse.BodyHandlers.ofInputStream());
    assertEquals(200, replayResp.statusCode());
    List<String> replayLines = new ArrayList<>();
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(replayResp.body(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        replayLines.add(line);
        if (line.equals(": connected")) {
          break;
        }
      }
    }
    assertTrue(
        replayLines.stream().anyMatch(l -> l.equals("event: BookingTicketsAvailable")),
        "Reconnect with Last-Event-ID: 1 must replay seq 2");
    assertFalse(
        replayLines.stream().anyMatch(l -> l.equals("event: BookingConfirmed")),
        "Reconnect with Last-Event-ID: 1 must NOT duplicate seq 1");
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
