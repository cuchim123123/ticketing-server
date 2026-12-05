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
    AtomicReference<String> lastConfirmBody = new AtomicReference<>();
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
                "{\"id\":\"pi_test_001\",\"client_secret\":\"pi_test_001_secret_xyz\",\"status\":\"requires_confirmation\"}"
                    .getBytes(StandardCharsets.UTF_8);
          } else if ("POST".equals(method)
              && path.contains("declined")
              && path.endsWith("/confirm")) {
            code = 402;
            respBytes = "{\"error\":{\"code\":\"card_declined\"}}".getBytes(StandardCharsets.UTF_8);
          } else if ("POST".equals(method) && path.endsWith("/confirm")) {
            lastConfirmBody.set(reqBody);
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

      // Step 1: Create PaymentIntent with confirm=false & card-only, returning client_secret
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
      assertEquals("pi_test_001_secret_xyz", init.clientSecret());
      assertTrue(lastCreateBody.get().contains("confirm=false"));
      assertTrue(lastCreateBody.get().contains("payment_method_types[]=card"));

      // Step 2: Explicit confirm MUST NOT hardcode pm_card_visa
      PaymentProviderPort.ProviderStatusOutcome confirmed =
          adapter.confirmCharge("pi_test_001", "idem-confirm-1");
      assertEquals(ProviderOutcomeClassification.CONFIRMED_COLLECTED, confirmed.classification());
      assertFalse(lastConfirmBody.get().contains("pm_card_visa"));

      // HTTP 402 card decline MUST stay PENDING (collectible until explicit cancel!)
      PaymentProviderPort.ProviderStatusOutcome declined =
          adapter.confirmCharge("pi_declined", "pm_real_customer", "idem-decline-1");
      assertEquals(ProviderOutcomeClassification.PENDING, declined.classification());

      // CV-08/18: 404 on inquiry MUST classify as UNKNOWN_OR_NOT_FOUND, NEVER definitively failed!
      PaymentProviderPort.ProviderStatusOutcome notFound =
          adapter.queryStatus("pi_missing", "idem-q-1");
      assertEquals(ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND, notFound.classification());

      // Explicit cancel -> DEFINITIVELY_CANCELLED
      PaymentProviderPort.ProviderCancelOutcome cancelled =
          adapter.cancelCharge("pi_test_001", "idem-cancel-1");
      assertEquals(
          ProviderOutcomeClassification.DEFINITIVELY_CANCELLED, cancelled.classification());

      // Full refund & refund status query -> confirmed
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
      assertTrue(adapter.queryRefundStatus("re_test_001", "idem-ref-1").confirmed());

      // Webhook HMAC-SHA256 verification: supports multiple v1= signatures (secret rotation),
      // rejects tampered/stale, classifies payment_intent.payment_failed as PENDING (not failed),
      // and cleanly ignores non-target Stripe event types.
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
              Map.of(
                  "Stripe-Signature",
                  "t=" + now.getEpochSecond() + ",v1=0000oldrotatedsig,v1=" + sig),
              now);
      assertEquals("evt_123", parsed.providerEventId());
      assertEquals(attemptId, parsed.attemptId());
      assertFalse(parsed.ignored());
      assertEquals(ProviderOutcomeClassification.CONFIRMED_COLLECTED, parsed.classification());

      String failedPayload =
          "{\"id\":\"evt_fail\",\"type\":\"payment_intent.payment_failed\",\"data\":{\"object\":{\"id\":\"pi_test_001\",\"metadata\":{\"attempt_id\":\""
              + attemptId
              + "\"}}}}";
      String failSig =
          StripePaymentProviderAdapter.computeHmacSha256Hex(
              whSecret, now.getEpochSecond() + "." + failedPayload);
      PaymentProviderPort.VerifiedWebhookEvent failedEvent =
          adapter.verifyAndParseWebhook(
              failedPayload,
              Map.of("Stripe-Signature", "t=" + now.getEpochSecond() + ",v1=" + failSig),
              now);
      assertEquals(ProviderOutcomeClassification.PENDING, failedEvent.classification());

      String otherPayload =
          "{\"id\":\"evt_charge_upd\",\"type\":\"charge.updated\",\"data\":{\"object\":{\"id\":\"ch_1\"}}}";
      String otherSig =
          StripePaymentProviderAdapter.computeHmacSha256Hex(
              whSecret, now.getEpochSecond() + "." + otherPayload);
      PaymentProviderPort.VerifiedWebhookEvent ignoredEvent =
          adapter.verifyAndParseWebhook(
              otherPayload,
              Map.of("Stripe-Signature", "t=" + now.getEpochSecond() + ",v1=" + otherSig),
              now);
      assertTrue(ignoredEvent.ignored());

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
