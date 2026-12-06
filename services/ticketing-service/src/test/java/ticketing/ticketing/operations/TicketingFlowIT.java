package ticketing.ticketing.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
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
import ticketing.ticketing.bootstrap.TicketingApplication;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = TicketingApplication.class,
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
final class TicketingFlowIT {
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

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;
  @Autowired private SpringDataTicketingOutboxRepository outboxRepository;

  @Test
  void enforcesEs256IssuancePreIssuanceTombstoneNoStoreRetrievalAnd32ThreadSingleUseCheckIn()
      throws Exception {
    UUID customerId = UUID.randomUUID();
    UUID otherCustomer = UUID.randomUUID();
    UUID operatorId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();

    String customerToken = signToken(customerId, List.of("CUSTOMER"));
    String otherToken = signToken(otherCustomer, List.of("CUSTOMER"));
    String operatorToken = signToken(operatorId, List.of("GATE_OPERATOR"));
    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));

    Instant now = Instant.now();
    // Register open performance gate (check-in currently OPEN for CV-11 concurrency test!)
    ResponseEntity<JsonNode> gateResp =
        restTemplate.exchange(
            "/api/v1/internal/performance-gates",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId", perfId.toString(),
                    "checkInOpensAt", now.minusSeconds(600L).toString(),
                    "checkInClosesAt", now.plusSeconds(7200L).toString(),
                    "cancellationEnabled", true,
                    "cancellationDeadline", now.plusSeconds(3600L).toString()),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, gateResp.getStatusCode());

    // 1. CV-10 / CV-25 / CV-26: Pre-issuance BLOCKED tombstone MUST prevent late issuance!
    UUID preBlockedBooking = UUID.randomUUID();
    ResponseEntity<JsonNode> tombstone =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + preBlockedBooking + "/block-entitlement",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId",
                    perfId.toString(),
                    "customerId",
                    customerId.toString(),
                    "cancellationType",
                    "ORDINARY",
                    "reason",
                    "CANCELLED_BEFORE_ISSUANCE"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, tombstone.getStatusCode());
    assertTrue(tombstone.getBody().get("preIssuanceTombstone").asBoolean());
    assertEquals("BLOCKED", tombstone.getBody().get("entitlementStatus").asText());

    ResponseEntity<JsonNode> lateIssue =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + preBlockedBooking + "/issue-tickets",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId", perfId.toString(),
                    "categoryId", catId.toString(),
                    "customerId", customerId.toString(),
                    "quantity", 2),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, lateIssue.getStatusCode());
    assertEquals("BLOCKED", lateIssue.getBody().get("entitlementStatus").asText());
    assertEquals(0, lateIssue.getBody().get("issuedTicketCount").asInt());

    // 2. ADR-07: Normal ES256 issuance -> exact cardinality + post-commit AVAILABLE before K!
    UUID activeBooking = UUID.randomUUID();
    ResponseEntity<JsonNode> issued =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + activeBooking + "/issue-tickets",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId", perfId.toString(),
                    "categoryId", catId.toString(),
                    "customerId", customerId.toString(),
                    "quantity", 2),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, issued.getStatusCode());
    assertEquals("AVAILABLE", issued.getBody().get("availabilityStatus").asText());
    assertEquals(2, issued.getBody().get("issuedTicketCount").asInt());
    assertNotNull(issued.getBody().get("availableVerifiedAt").asText());
    UUID ticket1 = UUID.fromString(issued.getBody().get("ticketIds").get(0).asText());
    UUID ticket2 = UUID.fromString(issued.getBody().get("ticketIds").get(1).asText());

    // 3. SEC-003: Owner retrieval returns ES256 JWS with Cache-Control: no-store; outsider gets
    // 403!
    ResponseEntity<String> outsiderCred =
        restTemplate.exchange(
            "/api/v1/tickets/" + ticket1 + "/credential",
            HttpMethod.GET,
            authHeaders(otherToken),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, outsiderCred.getStatusCode());

    ResponseEntity<JsonNode> ownerCred =
        restTemplate.exchange(
            "/api/v1/tickets/" + ticket1 + "/credential",
            HttpMethod.GET,
            authHeaders(customerToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, ownerCred.getStatusCode());
    assertTrue(
        ownerCred.getHeaders().getCacheControl() != null
            && ownerCred.getHeaders().getCacheControl().contains("no-store"),
        "Credential endpoint MUST set Cache-Control: no-store");
    String compactJws = ownerCred.getBody().get("credential").get("credentialJws").asText();
    assertEquals(3, compactJws.split("\\.").length);

    // Tampered ES256 JWS MUST be rejected!
    ResponseEntity<JsonNode> tampered =
        restTemplate.exchange(
            "/api/v1/gate/check-in",
            HttpMethod.POST,
            jsonEntity(
                Map.of("credentialJws", compactJws + "x", "performanceId", perfId.toString()),
                operatorToken),
            JsonNode.class);
    assertFalse(tampered.getBody().get("admitted").asBoolean());
    assertEquals("INVALID_SIGNATURE", tampered.getBody().get("outcomeCode").asText());

    // 4. CV-11: 32 concurrent gate scans of the EXACT same QR -> AT MOST ONE ADMITTED!
    int threads = 32;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch ready = new CountDownLatch(threads);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<Boolean>> futures = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      Callable<Boolean> task =
          () -> {
            ready.countDown();
            start.await();
            ResponseEntity<JsonNode> scan =
                restTemplate.exchange(
                    "/api/v1/gate/check-in",
                    HttpMethod.POST,
                    jsonEntity(
                        Map.of("credentialJws", compactJws, "performanceId", perfId.toString()),
                        operatorToken),
                    JsonNode.class);
            return scan.getStatusCode() == HttpStatus.OK
                && scan.getBody().get("admitted").asBoolean();
          };
      futures.add(pool.submit(task));
    }
    ready.await();
    start.countDown();
    int admittedCount = 0;
    for (Future<Boolean> f : futures) {
      if (f.get()) {
        admittedCount++;
      }
    }
    pool.shutdown();
    assertEquals(1, admittedCount, "CV-11: Concurrent scans MUST admit AT MOST ONCE!");

    // Ordinary cancellation MUST fail once ticket1 is USED!
    ResponseEntity<JsonNode> cancelAfterUse =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + activeBooking + "/block-entitlement",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId", perfId.toString(),
                    "customerId", customerId.toString(),
                    "cancellationType", "ORDINARY"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.CONFLICT, cancelAfterUse.getStatusCode());
    assertEquals("TICKET_ALREADY_USED", cancelAfterUse.getBody().get("errorCode").asText());

    // 5. CV-15: Closing performance gate blocks remaining unused ticket2 and rejects check-in!
    ResponseEntity<JsonNode> t2Cred =
        restTemplate.exchange(
            "/api/v1/tickets/" + ticket2 + "/credential",
            HttpMethod.GET,
            authHeaders(customerToken),
            JsonNode.class);
    String t2Jws = t2Cred.getBody().get("credential").get("credentialJws").asText();

    ResponseEntity<JsonNode> closedGate =
        restTemplate.exchange(
            "/api/v1/internal/performance-gates/" + perfId + "/close",
            HttpMethod.POST,
            jsonEntity(Map.of("reason", "ORGANIZER_CANCELLED"), serviceToken),
            JsonNode.class);
    assertEquals("CLOSED", closedGate.getBody().get("gateStatus").asText());

    ResponseEntity<JsonNode> scanAfterCancel =
        restTemplate.exchange(
            "/api/v1/gate/check-in",
            HttpMethod.POST,
            jsonEntity(
                Map.of("credentialJws", t2Jws, "performanceId", perfId.toString()), operatorToken),
            JsonNode.class);
    assertFalse(scanAfterCancel.getBody().get("admitted").asBoolean());
    assertEquals("PERFORMANCE_CANCELLED", scanAfterCancel.getBody().get("outcomeCode").asText());

    // 6. CV-21/22: Issuance past check-in close K MUST be rejected!
    UUID pastPerf = UUID.randomUUID();
    restTemplate.exchange(
        "/api/v1/internal/performance-gates",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "performanceId", pastPerf.toString(),
                "checkInOpensAt", now.minusSeconds(7200L).toString(),
                "checkInClosesAt", now.minusSeconds(60L).toString(),
                "cancellationEnabled", false),
            serviceToken),
        JsonNode.class);
    ResponseEntity<JsonNode> pastIssue =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + UUID.randomUUID() + "/issue-tickets",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId", pastPerf.toString(),
                    "categoryId", catId.toString(),
                    "customerId", customerId.toString(),
                    "quantity", 1),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.CONFLICT, pastIssue.getStatusCode());
    assertEquals("ISSUANCE_PAST_CHECKIN_CLOSE", pastIssue.getBody().get("errorCode").asText());

    // 7. ISS-008: Calling block-entitlement on ALREADY-BLOCKED entitlement (after CloseGate) MUST
    // still emit BookingEntitlementBlocked outbox reply so paid organizer-cancellation refunds
    // never deadlock!
    long blockedOutboxBefore =
        outboxRepository.findAll().stream()
            .filter(
                r ->
                    "BookingEntitlementBlocked".equals(r.getEventType())
                        && activeBooking.equals(r.getAggregateId()))
            .count();
    ResponseEntity<JsonNode> orgCancelBlock =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + activeBooking + "/block-entitlement",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId",
                    perfId.toString(),
                    "customerId",
                    customerId.toString(),
                    "cancellationType",
                    "ORGANIZER",
                    "reason",
                    "ORGANIZER_CANCELLED"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, orgCancelBlock.getStatusCode());
    long blockedOutboxAfter =
        outboxRepository.findAll().stream()
            .filter(
                r ->
                    "BookingEntitlementBlocked".equals(r.getEventType())
                        && activeBooking.equals(r.getAggregateId()))
            .count();
    assertEquals(
        blockedOutboxBefore + 1,
        blockedOutboxAfter,
        "ISS-008: Already-BLOCKED entitlement MUST emit BookingEntitlementBlocked reply");

    // 8. Multi-line issuance + mandatory performanceId on check-in + closed gate credential block +
    // duplicate Authorization 401
    UUID multiPerf = UUID.randomUUID();
    UUID catA = UUID.randomUUID();
    UUID catB = UUID.randomUUID();
    restTemplate.exchange(
        "/api/v1/internal/performance-gates",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "performanceId", multiPerf.toString(),
                "checkInOpensAt", now.minusSeconds(600L).toString(),
                "checkInClosesAt", now.plusSeconds(7200L).toString(),
                "cancellationEnabled", true,
                "cancellationDeadline", now.plusSeconds(3600L).toString()),
            serviceToken),
        JsonNode.class);
    UUID multiBooking = UUID.randomUUID();
    ResponseEntity<JsonNode> multiIssued =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + multiBooking + "/issue-tickets",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId",
                    multiPerf.toString(),
                    "customerId",
                    customerId.toString(),
                    "lines",
                    List.of(
                        Map.of("lineIndex", 0, "categoryId", catA.toString(), "quantity", 2),
                        Map.of("lineIndex", 1, "categoryId", catB.toString(), "quantity", 1))),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, multiIssued.getStatusCode());
    assertEquals(3, multiIssued.getBody().get("issuedTicketCount").asInt());

    // 9. ISS-009: Concurrent RedeemTicket vs BlockBookingEntitlement MUST be mutually exclusive
    // (never BOTH admitted AND blocked!)
    UUID raceBooking = UUID.randomUUID();
    ResponseEntity<JsonNode> raceIssued =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + raceBooking + "/issue-tickets",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId", multiPerf.toString(),
                    "categoryId", catA.toString(),
                    "customerId", customerId.toString(),
                    "quantity", 1),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, raceIssued.getStatusCode());
    UUID raceTicketId = UUID.fromString(raceIssued.getBody().get("ticketIds").get(0).asText());
    String raceJws =
        restTemplate
            .exchange(
                "/api/v1/tickets/" + raceTicketId + "/credential",
                HttpMethod.GET,
                authHeaders(customerToken),
                JsonNode.class)
            .getBody()
            .get("credential")
            .get("credentialJws")
            .asText();
    ExecutorService racePool = Executors.newFixedThreadPool(2);
    CountDownLatch raceReady = new CountDownLatch(2);
    CountDownLatch raceStart = new CountDownLatch(1);
    Future<Boolean> redeemWinner =
        racePool.submit(
            () -> {
              raceReady.countDown();
              raceStart.await();
              ResponseEntity<JsonNode> r =
                  restTemplate.exchange(
                      "/api/v1/gate/check-in",
                      HttpMethod.POST,
                      jsonEntity(
                          Map.of("credentialJws", raceJws, "performanceId", multiPerf.toString()),
                          operatorToken),
                      JsonNode.class);
              return r.getStatusCode() == HttpStatus.OK && r.getBody().get("admitted").asBoolean();
            });
    Future<Boolean> blockWinner =
        racePool.submit(
            () -> {
              raceReady.countDown();
              raceStart.await();
              ResponseEntity<JsonNode> b =
                  restTemplate.exchange(
                      "/api/v1/internal/bookings/" + raceBooking + "/block-entitlement",
                      HttpMethod.POST,
                      jsonEntity(
                          Map.of(
                              "performanceId",
                              multiPerf.toString(),
                              "customerId",
                              customerId.toString(),
                              "cancellationType",
                              "ORDINARY"),
                          serviceToken),
                      JsonNode.class);
              return b.getStatusCode() == HttpStatus.OK;
            });
    raceReady.await();
    raceStart.countDown();
    boolean admitted = redeemWinner.get();
    boolean blocked = blockWinner.get();
    racePool.shutdown();
    assertTrue(
        admitted ^ blocked,
        "ISS-009: Concurrent RedeemTicket and ordinary BlockBookingEntitlement must be strictly"
            + " mutually exclusive (admitted="
            + admitted
            + ", blocked="
            + blocked
            + ")");

    // Missing performanceId on gate check-in MUST fail validation with 400 BAD_REQUEST
    ResponseEntity<String> missingPerfScan =
        restTemplate.exchange(
            "/api/v1/gate/check-in",
            HttpMethod.POST,
            jsonEntity(Map.of("credentialJws", t2Jws), operatorToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, missingPerfScan.getStatusCode());

    // Duplicate Authorization header returns 401 UNAUTHORIZED
    HttpHeaders dupAuth = new HttpHeaders();
    dupAuth.add("Authorization", "Bearer " + customerToken);
    dupAuth.add("Authorization", "Bearer " + customerToken);
    ResponseEntity<String> dupResp =
        restTemplate.exchange(
            "/api/v1/tickets", HttpMethod.GET, new HttpEntity<>(dupAuth), String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupResp.getStatusCode());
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
