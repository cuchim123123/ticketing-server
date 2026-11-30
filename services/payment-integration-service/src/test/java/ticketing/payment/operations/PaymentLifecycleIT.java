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
import ticketing.payment.bootstrap.PaymentIntegrationApplication;

@ActiveProfiles("test")
@SpringBootTest(
    classes = PaymentIntegrationApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "spring.datasource.url=jdbc:h2:mem:payment_lifecycle_it;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;INIT=RUNSCRIPT FROM 'classpath:h2-init-payment.sql'",
      "spring.datasource.driver-class-name=org.h2.Driver",
      "spring.datasource.username=sa",
      "spring.datasource.password=",
      "spring.flyway.enabled=false",
      "spring.jpa.hibernate.ddl-auto=validate",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.audience=ticketing-api"
    })
@AutoConfigureObservability
final class PaymentLifecycleIT {
  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();
  private static final AtomicInteger QUERY_MODE = new AtomicInteger(0);
  private static final HttpServer STRIPE_STUB = startStripeStub();

  @DynamicPropertySource
  static void registerProps(DynamicPropertyRegistry registry) {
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

  @Test
  void enforcesTwoStepConfirmSafeReleaseNotFoundQuarantineAndIdempotentRefundsCv07Cv08Cv23Cv24()
      throws Exception {
    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));
    String customerToken = signToken(UUID.randomUUID(), List.of("CUSTOMER"));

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
                UUID.randomUUID(),
                "amountMinorUnits",
                5000L,
                "currency",
                "USD"),
            serviceToken),
        JsonNode.class);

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

    // 2. Two-step manual confirm -> COLLECTED -> CV-24 idempotent full refund & over-refund guard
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
                UUID.randomUUID(),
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
