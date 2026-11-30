package ticketing.payment.modules.payment.application.models;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public record PaymentProviderView(
    String providerCode,
    String displayName,
    boolean enabled,
    Set<String> supportedCurrencies,
    boolean supportsIdempotentCreate,
    boolean supportsExplicitCancel,
    boolean supportsPartialRefund,
    boolean supportsSynchronousStatusQuery,
    boolean supportsSignedWebhooks) {
  public PaymentProviderView {
    supportedCurrencies = supportedCurrencies == null ? Set.of() : Set.copyOf(supportedCurrencies);
  }

  public record AttemptView(
      UUID attemptId,
      String providerCode,
      int attemptNumber,
      String idempotencyKey,
      String providerReference,
      String status,
      boolean definitivelyNonCollectible,
      String failureReason,
      Instant createdAt,
      Instant updatedAt) {}

  public record SessionView(
      UUID paymentSessionId,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      long amountMinorUnits,
      String currency,
      String initiationGateStatus,
      String collectionStatus,
      String activeProviderCode,
      String collectedProviderCode,
      boolean safeForUnpaidRelease,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<AttemptView> attempts) {
    public SessionView {
      attempts = List.copyOf(attempts);
    }
  }

  public record QuarantineView(
      UUID quarantineId,
      UUID paymentSessionId,
      UUID bookingId,
      String providerCode,
      String reason,
      String status,
      Instant createdAt,
      Instant resolvedAt) {}
}
