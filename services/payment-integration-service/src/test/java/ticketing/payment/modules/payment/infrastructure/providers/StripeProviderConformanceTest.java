package ticketing.payment.modules.payment.infrastructure.providers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import ticketing.payment.modules.payment.application.exceptions.WebhookVerificationException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;

final class StripeProviderConformanceTest {
  @Test
  void executesTwoStepManualConfirmCancelRefundAndValidatesRawBodyHmacSignature() throws Exception {
    AtomicReference<String> lastCreateBody = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/v1/payment_intents",
        ex -> {
          String path = ex.getRequestURI().getPath();
          String method = ex.getRequestMethod();
          String reqBody = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
          byte[] respBytes;
          int code = 200;
          if ("POST".equals(method) && "/v1/payment_intents".equals(path)) {
            lastCreateBody.set(reqBody);
            respBytes =
                "{\"id\":\"pi_test_001\",\"status\":\"requires_confirmation\"}"
                    .getBytes(StandardCharsets.UTF_8);
          } else if ("POST".equals(method) && path.endsWith("/confirm")) {
            respBytes =
                "{\"id\":\"pi_test_001\",\"status\":\"succeeded\"}"
                    .getBytes(StandardCharsets.UTF_8);
          } else if ("POST".equals(method) && path.endsWith("/cancel")) {
            respBytes =
                "{\"id\":\"pi_test_001\",\"status\":\"canceled\"}".getBytes(StandardCharsets.UTF_8);
          } else if ("GET".equals(method) && path.contains("missing")) {
            code = 404;
            respBytes = "{\"error\":\"not_found\"}".getBytes(StandardCharsets.UTF_8);
          } else {
            respBytes =
                "{\"id\":\"pi_test_001\",\"status\":\"processing\"}"
                    .getBytes(StandardCharsets.UTF_8);
          }
          ex.sendResponseHeaders(code, respBytes.length);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(respBytes);
          }
        });
    server.createContext(
        "/v1/refunds",
        ex -> {
          byte[] respBytes =
              "{\"id\":\"re_test_001\",\"status\":\"succeeded\"}".getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(200, respBytes.length);
          try (OutputStream out = ex.getResponseBody()) {
            out.write(respBytes);
          }
        });
    server.start();
    try {
      String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
      String whSecret = "whsec_local_conformance_test";
      StripePaymentProviderAdapter adapter =
          new StripePaymentProviderAdapter(
              "sk_test_local_conformance", whSecret, baseUrl, "", 300L, new ObjectMapper());
      assertTrue(adapter.capabilities().enabled());

      // Disabled when secretKey is blank (default deployment never fabricates!)
      StripePaymentProviderAdapter disabled =
          new StripePaymentProviderAdapter("", "", baseUrl, "", 300L, new ObjectMapper());
      assertFalse(disabled.capabilities().enabled());

      // Step 1: Create PaymentIntent with confirm=false & card-only
      UUID attemptId = UUID.randomUUID();
      PaymentProviderPort.ProviderInitiationOutcome init =
          adapter.initiateCharge(
              new PaymentProviderPort.ProviderInitiationRequest(
                  UUID.randomUUID(),
                  attemptId,
                  UUID.randomUUID(),
                  new PaymentMoney(2500L, "USD"),
                  "idem-create-1",
                  "https://app.example/return"));
      assertEquals(ProviderOutcomeClassification.PENDING, init.classification());
      assertEquals("pi_test_001", init.providerReference());
      assertTrue(lastCreateBody.get().contains("confirm=false"));
      assertTrue(lastCreateBody.get().contains("payment_method_types[]=card"));

      // Step 2: Explicit confirm -> CONFIRMED_COLLECTED
      PaymentProviderPort.ProviderStatusOutcome confirmed =
          adapter.confirmCharge("pi_test_001", "idem-confirm-1");
      assertEquals(ProviderOutcomeClassification.CONFIRMED_COLLECTED, confirmed.classification());

      // CV-08/18: 404 on inquiry MUST classify as UNKNOWN_OR_NOT_FOUND, NEVER definitively failed!
      PaymentProviderPort.ProviderStatusOutcome notFound =
          adapter.queryStatus("pi_missing", "idem-q-1");
      assertEquals(ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND, notFound.classification());

      // Explicit cancel -> DEFINITIVELY_CANCELLED
      PaymentProviderPort.ProviderCancelOutcome cancelled =
          adapter.cancelCharge("pi_test_001", "idem-cancel-1");
      assertEquals(
          ProviderOutcomeClassification.DEFINITIVELY_CANCELLED, cancelled.classification());

      // Full refund -> confirmed
      PaymentProviderPort.ProviderRefundOutcome refund =
          adapter.refundCharge(
              new PaymentProviderPort.ProviderRefundRequest(
                  UUID.randomUUID(),
                  "pi_test_001",
                  new PaymentMoney(2500L, "USD"),
                  "idem-ref-1",
                  "CUSTOMER_CANCELLED"));
      assertTrue(refund.confirmed());
      assertEquals("re_test_001", refund.providerRefundReference());

      // Webhook HMAC-SHA256 verification: valid passes, tampered fails, stale (> 300s) fails!
      Instant now = Instant.parse("2026-12-01T10:00:00Z");
      String rawPayload =
          "{\"id\":\"evt_123\",\"type\":\"payment_intent.succeeded\",\"data\":{\"object\":{\"id\":\"pi_test_001\",\"metadata\":{\"attempt_id\":\""
              + attemptId
              + "\"}}}}";
      String sig =
          StripePaymentProviderAdapter.computeHmacSha256Hex(
              whSecret, now.getEpochSecond() + "." + rawPayload);
      PaymentProviderPort.VerifiedWebhookEvent parsed =
          adapter.verifyAndParseWebhook(
              rawPayload,
              Map.of("Stripe-Signature", "t=" + now.getEpochSecond() + ",v1=" + sig),
              now);
      assertEquals("evt_123", parsed.providerEventId());
      assertEquals(attemptId, parsed.attemptId());
      assertEquals(ProviderOutcomeClassification.CONFIRMED_COLLECTED, parsed.classification());

      assertThrows(
          WebhookVerificationException.class,
          () ->
              adapter.verifyAndParseWebhook(
                  rawPayload + " ",
                  Map.of("Stripe-Signature", "t=" + now.getEpochSecond() + ",v1=" + sig),
                  now));
      assertThrows(
          WebhookVerificationException.class,
          () ->
              adapter.verifyAndParseWebhook(
                  rawPayload,
                  Map.of("Stripe-Signature", "t=" + now.getEpochSecond() + ",v1=" + sig),
                  now.plusSeconds(600L)));
    } finally {
      server.stop(0);
    }
  }
}
