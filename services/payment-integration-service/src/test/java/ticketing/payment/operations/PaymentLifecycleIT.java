package ticketing.payment.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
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
import ticketing.payment.bootstrap.PaymentIntegrationApplication;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentOutboxJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.providers.StripePaymentProviderAdapter;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = PaymentIntegrationApplication.class,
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
final class PaymentLifecycleIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();
  private static final AtomicInteger QUERY_MODE = new AtomicInteger(0);
  private static final HttpServer STRIPE_STUB = startStripeStub();

  @DynamicPropertySource
  static void registerProps(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    registry.add("ticketing.security.public-key-pem", () -> pem);
    registry.add("ticketing.payment.stripe.secret-key", () -> "sk_test_lifecycle_it");
    registry.add("ticketing.payment.stripe.webhook-signing-secret", () -> "whsec_lifecycle_it");
    registry.add(
        "ticketing.payment.stripe.api-base-url",
        () -> "http://127.0.0.1:" + STRIPE_STUB.getAddress().getPort());
  }

  @AfterAll
  static void stopServer() {
    STRIPE_STUB.stop(0);
  }

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;
  @Autowired private SpringDataPaymentOutboxRepository outboxRepository;

  @Test
  void enforcesTwoStepConfirmSafeReleaseNotFoundQuarantineAndIdempotentRefundsCv07Cv08Cv23Cv24()
      throws Exception {
    UUID ownerId = UUID.randomUUID();
    UUID intruderId = UUID.randomUUID();
    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));
    String customerToken = signToken(ownerId, List.of("CUSTOMER"));
    String intruderToken = signToken(intruderId, List.of("CUSTOMER"));

    // 1. CV-07/CV-08/CV-18/CV-23: Unresolved / NOT_FOUND attempt MUST block release until canceled
    UUID bUnpaid = UUID.randomUUID();
    restTemplate.exchange(
        "/api/v1/internal/payment-sessions",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "bookingId",
                bUnpaid,
                "performanceId",
                UUID.randomUUID(),
                "customerId",
                ownerId,
                "amountMinorUnits",
                5000L,
                "currency",
                "USD",
                "checkoutDeadline",
                Instant.now().plusSeconds(600).toString()),
            serviceToken),
        JsonNode.class);

    // ISS-014 IDOR guard: intruder CANNOT initiate attempt or read another customer's session
    ResponseEntity<String> idorAttempt =
        restTemplate.exchange(
            "/api/v1/bookings/" + bUnpaid + "/payment-attempts",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "preferredProviderCode",
                    "STRIPE",
                    "idempotencyKey",
                    "idem-intruder-" + bUnpaid,
                    "confirmImmediately",
                    false),
                intruderToken),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, idorAttempt.getStatusCode());

    ResponseEntity<String> idorRead =
        restTemplate.exchange(
            "/api/v1/payment-sessions/by-booking/" + bUnpaid,
            HttpMethod.GET,
            new HttpEntity<>(bearerHeaders(intruderToken)),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, idorRead.getStatusCode());

    // Owner read succeeds
    ResponseEntity<JsonNode> ownerRead =
        restTemplate.exchange(
            "/api/v1/payment-sessions/by-booking/" + bUnpaid,
            HttpMethod.GET,
            new HttpEntity<>(bearerHeaders(customerToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, ownerRead.getStatusCode());

    // Create unconfirmed attempt (confirmImmediately=false -> PENDING)
    ResponseEntity<JsonNode> initUnpaid =
        restTemplate.exchange(
            "/api/v1/bookings/" + bUnpaid + "/payment-attempts",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "preferredProviderCode",
                    "STRIPE",
                    "idempotencyKey",
                    "idem-" + bUnpaid,
                    "confirmImmediately",
                    false),
                customerToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, initUnpaid.getStatusCode());
    assertEquals("PENDING", initUnpaid.getBody().get("attemptStatus").asText());

    // Idempotent replay with same idempotencyKey returns existing attempt without error!
    ResponseEntity<JsonNode> initReplay =
        restTemplate.exchange(
            "/api/v1/bookings/" + bUnpaid + "/payment-attempts",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "preferredProviderCode",
                    "STRIPE",
                    "idempotencyKey",
                    "idem-" + bUnpaid,
                    "confirmImmediately",
                    false),
                customerToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, initReplay.getStatusCode());
    assertEquals(
        initUnpaid.getBody().get("attemptId").asText(),
        initReplay.getBody().get("attemptId").asText());

    // Close gate -> still NOT safe because attempt is PENDING!
    restTemplate.exchange(
        "/api/v1/internal/payment-sessions/" + bUnpaid + "/close-initiation-gate",
        HttpMethod.POST,
        jsonEntity(Map.of("reason", "HOLD_EXPIRED"), serviceToken),
        JsonNode.class);

    // Reconcile when provider returns 404 (NOT_FOUND) -> MUST stay UNKNOWN, release DENIED!
    QUERY_MODE.set(1);
    ResponseEntity<JsonNode> reconNotFound =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bUnpaid + "/reconcile",
            HttpMethod.POST,
            jsonEntity(Map.of("attemptCancel", false), serviceToken),
            JsonNode.class);
    assertEquals("UNKNOWN", reconNotFound.getBody().get("attemptStatus").asText());
    assertFalse(reconNotFound.getBody().get("safeForUnpaidRelease").asBoolean());

    ResponseEntity<JsonNode> deniedRelease =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bUnpaid + "/release-authorization",
            HttpMethod.POST,
            jsonEntity(Map.of("reason", "TRY_RELEASE"), serviceToken),
            JsonNode.class);
    assertFalse(deniedRelease.getBody().get("authorized").asBoolean());

    // Explicit provider cancel -> DEFINITIVELY_CANCELLED -> ReleaseAuthorization ISSUED!
    QUERY_MODE.set(0);
    ResponseEntity<JsonNode> reconCanceled =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bUnpaid + "/reconcile",
            HttpMethod.POST,
            jsonEntity(Map.of("attemptCancel", true), serviceToken),
            JsonNode.class);
    assertEquals("DEFINITIVELY_CANCELLED", reconCanceled.getBody().get("attemptStatus").asText());
    assertTrue(reconCanceled.getBody().get("safeForUnpaidRelease").asBoolean());

    ResponseEntity<JsonNode> grantedRelease =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bUnpaid + "/release-authorization",
            HttpMethod.POST,
            jsonEntity(Map.of("reason", "VERIFIED_CANCELLED"), serviceToken),
            JsonNode.class);
    assertTrue(grantedRelease.getBody().get("authorized").asBoolean());
    assertNotNull(grantedRelease.getBody().get("releaseAuthorizationId").asText());

    // ISS-011 & ISS-012: Raw-byte Stripe webhook arriving AFTER ReleaseAuthorization quarantines
    // with ONLY a QUARANTINED outbox message (never dual COLLECTED + QUARANTINED!)
    String unpaidAttemptId = initUnpaid.getBody().get("attemptId").asText();
    long nowEpoch = Instant.now().getEpochSecond();
    String rawStripeJson =
        "{  \"id\": \"evt_late_after_release\", \"type\": \"payment_intent.succeeded\", "
            + "\"data\": { \"object\": { \"id\": \"pi_late_1\", \"metadata\": { \"attempt_id\": \""
            + unpaidAttemptId
            + "\" } } } }";
    String stripeSig =
        StripePaymentProviderAdapter.computeHmacSha256Hex(
            "whsec_lifecycle_it", nowEpoch + "." + rawStripeJson);
    HttpHeaders whHeaders = new HttpHeaders();
    whHeaders.setContentType(MediaType.APPLICATION_JSON);
    whHeaders.set("Stripe-Signature", "t=" + nowEpoch + ",v1=" + stripeSig);
    ResponseEntity<JsonNode> lateWebhook =
        restTemplate.exchange(
            "/api/v1/webhooks/payments/stripe",
            HttpMethod.POST,
            new HttpEntity<>(rawStripeJson, whHeaders),
            JsonNode.class);
    assertEquals(HttpStatus.ACCEPTED, lateWebhook.getStatusCode());
    assertTrue(lateWebhook.getBody().get("quarantined").asBoolean());
    List<PaymentOutboxJpaEntity> unpaidOutcomes =
        outboxRepository.findAll().stream()
            .filter(
                row ->
                    "PaymentOutcomeReported".equals(row.getEventType())
                        && row.getPayloadJson().contains(bUnpaid.toString()))
            .toList();
    assertTrue(
        unpaidOutcomes.stream().noneMatch(r -> r.getPayloadJson().contains("\"COLLECTED\"")),
        "Quarantined late collection MUST NOT emit COLLECTED alongside QUARANTINED");
    assertTrue(
        unpaidOutcomes.stream().anyMatch(r -> r.getPayloadJson().contains("\"QUARANTINED\"")));

    // 2. Expired checkout deadline MUST reject attempt initiation at authoritative TX1 boundary
    UUID bExpired = UUID.randomUUID();
    restTemplate.exchange(
        "/api/v1/internal/payment-sessions",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "bookingId",
                bExpired,
                "performanceId",
                UUID.randomUUID(),
                "customerId",
                ownerId,
                "amountMinorUnits",
                5000L,
                "currency",
                "USD",
                "checkoutDeadline",
                Instant.now().minusSeconds(10).toString()),
            serviceToken),
        JsonNode.class);
    ResponseEntity<String> expiredAttempt =
        restTemplate.exchange(
            "/api/v1/bookings/" + bExpired + "/payment-attempts",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "preferredProviderCode",
                    "STRIPE",
                    "idempotencyKey",
                    "idem-exp-" + bExpired,
                    "confirmImmediately",
                    false),
                customerToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, expiredAttempt.getStatusCode());

    // 3. Two-step manual confirm -> COLLECTED -> CV-24 idempotent full refund & over-refund guard
    UUID bPaid = UUID.randomUUID();
    restTemplate.exchange(
        "/api/v1/internal/payment-sessions",
        HttpMethod.POST,
        jsonEntity(
            Map.of(
                "bookingId",
                bPaid,
                "performanceId",
                UUID.randomUUID(),
                "customerId",
                ownerId,
                "amountMinorUnits",
                8000L,
                "currency",
                "USD"),
            serviceToken),
        JsonNode.class);
    ResponseEntity<JsonNode> paidAttempt =
        restTemplate.exchange(
            "/api/v1/bookings/" + bPaid + "/payment-attempts",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "preferredProviderCode",
                    "STRIPE",
                    "idempotencyKey",
                    "idem-" + bPaid,
                    "confirmImmediately",
                    true),
                customerToken),
            JsonNode.class);
    assertEquals("CONFIRMED_COLLECTED", paidAttempt.getBody().get("attemptStatus").asText());
    assertEquals("COLLECTED", paidAttempt.getBody().get("collectionStatus").asText());

    ResponseEntity<JsonNode> refund1 =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bPaid + "/refunds",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "amountMinorUnits",
                    8000L,
                    "currency",
                    "USD",
                    "idempotencyKey",
                    "ref-" + bPaid,
                    "reason",
                    "CUSTOMER_CANCELLED"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, refund1.getStatusCode());
    assertEquals("CONFIRMED", refund1.getBody().get("status").asText());
    assertFalse(refund1.getBody().get("idempotentReplay").asBoolean());

    // Replay with same idempotencyKey returns cached refund without double-refunding!
    ResponseEntity<JsonNode> refundReplay =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bPaid + "/refunds",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "amountMinorUnits",
                    8000L,
                    "currency",
                    "USD",
                    "idempotencyKey",
                    "ref-" + bPaid,
                    "reason",
                    "CUSTOMER_CANCELLED"),
                serviceToken),
            JsonNode.class);
    assertTrue(refundReplay.getBody().get("idempotentReplay").asBoolean());
    assertEquals(
        refund1.getBody().get("refundId").asText(),
        refundReplay.getBody().get("refundId").asText());

    // Second distinct refund key exceeding collected amount MUST be rejected!
    ResponseEntity<String> overRefund =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + bPaid + "/refunds",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "amountMinorUnits",
                    100L,
                    "currency",
                    "USD",
                    "idempotencyKey",
                    "ref-extra-" + bPaid,
                    "reason",
                    "OVER_REFUND"),
                serviceToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, overRefund.getStatusCode());

    // 4. Duplicate Authorization header returns 401 UNAUTHORIZED
    HttpHeaders dupAuth = new HttpHeaders();
    dupAuth.add("Authorization", "Bearer " + customerToken);
    dupAuth.add("Authorization", "Bearer " + customerToken);
    ResponseEntity<String> dupResp =
        restTemplate.exchange(
            "/api/v1/payment-sessions/by-booking/" + bPaid,
            HttpMethod.GET,
            new HttpEntity<>(dupAuth),
            String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupResp.getStatusCode());
  }

  private static HttpServer startStripeStub() {
    try {
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/v1/payment_intents",
          ex -> {
            String path = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();
            int status = 200;
            String body;
            if ("POST".equals(method) && "/v1/payment_intents".equals(path)) {
              body =
                  "{\"id\":\"pi_it_"
                      + UUID.randomUUID()
                      + "\",\"status\":\"requires_confirmation\"}";
            } else if ("POST".equals(method) && path.endsWith("/confirm")) {
              body = "{\"id\":\"pi_it_confirmed\",\"status\":\"succeeded\"}";
            } else if ("POST".equals(method) && path.endsWith("/cancel")) {
              body = "{\"id\":\"pi_it_cancelled\",\"status\":\"canceled\"}";
            } else if (QUERY_MODE.get() == 1) {
              status = 404;
              body = "{\"error\":\"not_found\"}";
            } else {
              body = "{\"id\":\"pi_it_pending\",\"status\":\"processing\"}";
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = ex.getResponseBody()) {
              out.write(bytes);
            }
          });
      server.createContext(
          "/v1/refunds",
          ex -> {
            byte[] bytes =
                "{\"id\":\"re_it_001\",\"status\":\"succeeded\"}".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = ex.getResponseBody()) {
              out.write(bytes);
            }
          });
      server.start();
      return server;
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }

  private HttpHeaders bearerHeaders(String token) {
    HttpHeaders h = new HttpHeaders();
    h.setBearerAuth(token);
    return h;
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
