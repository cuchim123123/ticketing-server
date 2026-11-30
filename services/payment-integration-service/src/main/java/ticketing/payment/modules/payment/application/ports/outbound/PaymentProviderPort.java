package ticketing.payment.modules.payment.application.ports.outbound;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;

public interface PaymentProviderPort {
  PaymentProviderCapabilities capabilities();

  ProviderInitiationOutcome initiateCharge(ProviderInitiationRequest request);

  default ProviderStatusOutcome confirmCharge(
      String providerReference, String confirmIdempotencyKey) {
    return queryStatus(providerReference, confirmIdempotencyKey);
  }

  ProviderStatusOutcome queryStatus(String providerReference, String idempotencyKey);

  ProviderCancelOutcome cancelCharge(String providerReference, String idempotencyKey);

  ProviderRefundOutcome refundCharge(ProviderRefundRequest request);

  VerifiedWebhookEvent verifyAndParseWebhook(
      String rawBody, Map<String, String> headers, Instant receivedAt);

  record ProviderInitiationRequest(
      UUID paymentSessionId,
      UUID attemptId,
      UUID bookingId,
      PaymentMoney amount,
      String idempotencyKey,
      String returnUrl) {}

  record ProviderInitiationOutcome(
      ProviderOutcomeClassification classification,
      String providerReference,
      String redirectUrl,
      String reason) {}

  record ProviderStatusOutcome(
      ProviderOutcomeClassification classification, String providerReference, String reason) {}

  record ProviderCancelOutcome(
      ProviderOutcomeClassification classification, String providerReference, String reason) {}

  record ProviderRefundRequest(
      UUID refundId,
      String providerReference,
      PaymentMoney amount,
      String idempotencyKey,
      String reason) {}

  record ProviderRefundOutcome(
      boolean confirmed, boolean pending, String providerRefundReference, String reason) {}

  record VerifiedWebhookEvent(
      String providerEventId,
      UUID attemptId,
      String providerReference,
      ProviderOutcomeClassification classification,
      String reason) {}
}
