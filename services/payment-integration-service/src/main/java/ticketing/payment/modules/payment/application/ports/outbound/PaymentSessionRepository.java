package ticketing.payment.modules.payment.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.RefundOperation;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentClosureTombstone;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ReleaseAuthorization;

public interface PaymentSessionRepository {
  Optional<PaymentSession> findByBookingId(UUID bookingId);

  Optional<PaymentSession> findByAttemptId(PaymentAttemptId attemptId);

  PaymentSession save(PaymentSession session);

  Optional<PaymentClosureTombstone> findClosureTombstone(UUID bookingId);

  PaymentClosureTombstone saveClosureTombstone(PaymentClosureTombstone tombstone);

  boolean recordWebhookInboxIfAbsent(
      ProviderCode providerCode, String providerEventId, boolean verified, String payloadJson);

  void recordQuarantine(
      UUID paymentSessionId, UUID bookingId, ProviderCode providerCode, String reason);

  Optional<RefundOperation> findRefundByIdempotencyKey(String idempotencyKey);

  List<RefundOperation> findRefundsBySessionId(UUID paymentSessionId);

  RefundOperation saveRefund(UUID paymentSessionId, UUID bookingId, RefundOperation refund);

  Optional<ReleaseAuthorization> findReleaseAuthorizationByBookingId(UUID bookingId);

  ReleaseAuthorization saveReleaseAuthorization(ReleaseAuthorization authorization);
}
