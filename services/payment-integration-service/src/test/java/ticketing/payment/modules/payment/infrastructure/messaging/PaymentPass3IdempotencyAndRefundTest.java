package ticketing.payment.modules.payment.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptCommand;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundCommand;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.entities.RefundOperation;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.CollectionStatus;
import ticketing.payment.modules.payment.domain.valueobjects.InitiationGateStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentSessionId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.RefundOperationId;
import ticketing.payment.modules.payment.domain.valueobjects.RefundStatus;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

final class PaymentPass3IdempotencyAndRefundTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final TransactionRunner DIRECT_TX =
      new TransactionRunner() {
        @Override
        public <T> T execute(java.util.function.Supplier<T> work) {
          return work.get();
        }
      };

  @Test
  void aud17RejectsDispatchingReplayAfterDeadlineOrClosedGateAndClosesGate() {
    UUID sessionId = UUID.randomUUID();
    UUID bookingId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    PaymentMoney money = new PaymentMoney(5000L, "USD");

    PaymentAttempt dispatching =
        PaymentAttempt.reconstitute(
            new PaymentAttemptId(UUID.randomUUID()),
            ProviderCode.of("stripe"),
            1,
            "idem-1",
            null,
            AttemptStatus.DISPATCHING,
            null,
            1L,
            NOW.minusSeconds(60),
            NOW.minusSeconds(60));
    PaymentSession expiredSession =
        PaymentSession.reconstitute(
            new PaymentSessionId(sessionId),
            bookingId,
            perfId,
            custId,
            money,
            NOW.minusSeconds(30),
            InitiationGateStatus.OPEN,
            CollectionStatus.NOT_COLLECTED,
            ProviderCode.of("stripe"),
            null,
            1L,
            NOW.minusSeconds(600),
            NOW.minusSeconds(300),
            List.of(dispatching));

    PaymentSessionRepository repo = mock(PaymentSessionRepository.class);
    PaymentProviderRegistry registry = mock(PaymentProviderRegistry.class);
    PaymentProviderPort provider = mock(PaymentProviderPort.class);
    when(repo.findByBookingIdForUpdate(bookingId)).thenReturn(Optional.of(expiredSession));
    when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));

    InitiateAttemptHandler handler =
        new InitiateAttemptHandler(repo, registry, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    assertThrows(
        PaymentDomainException.class,
        () ->
            handler.handle(
                new InitiateAttemptCommand(
                    bookingId, custId, false, "stripe", "idem-1", null, "pm_card_visa", true)));

    verify(provider, never()).initiateCharge(any());
    assertEquals(InitiationGateStatus.CLOSED, expiredSession.initiationGateStatus());
    assertEquals(AttemptStatus.DEFINITIVELY_CANCELLED, dispatching.status());
  }

  @Test
  void aud17RequestRefundRedrivesStuckRequestedRefundAfterCrashWithoutProviderRef() {
    UUID sessionId = UUID.randomUUID();
    UUID bookingId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID collectedAttemptId = UUID.randomUUID();
    UUID refundId = UUID.randomUUID();
    PaymentMoney money = new PaymentMoney(5000L, "USD");

    PaymentAttempt collectedAttempt =
        PaymentAttempt.reconstitute(
            new PaymentAttemptId(collectedAttemptId),
            ProviderCode.of("stripe"),
            1,
            "attempt-1",
            "pi_collected_1",
            AttemptStatus.CONFIRMED_COLLECTED,
            null,
            1L,
            NOW.minusSeconds(300),
            NOW.minusSeconds(120));
    PaymentSession collected =
        PaymentSession.reconstitute(
            new PaymentSessionId(sessionId),
            bookingId,
            perfId,
            custId,
            money,
            NOW.minusSeconds(60),
            InitiationGateStatus.CLOSED,
            CollectionStatus.COLLECTED,
            ProviderCode.of("stripe"),
            ProviderCode.of("stripe"),
            2L,
            NOW.minusSeconds(600),
            NOW.minusSeconds(120),
            List.of(collectedAttempt));
    RefundOperation crashedBeforeProviderCall =
        RefundOperation.reconstitute(
            new RefundOperationId(refundId),
            ProviderCode.of("stripe"),
            money,
            "USER_CANCEL",
            RefundStatus.REQUESTED,
            null,
            "refund-" + bookingId,
            NOW.minusSeconds(10),
            NOW.minusSeconds(10));

    PaymentSessionRepository repo = mock(PaymentSessionRepository.class);
    PaymentProviderRegistry registry = mock(PaymentProviderRegistry.class);
    PaymentProviderPort provider = mock(PaymentProviderPort.class);

    when(repo.findByBookingIdForUpdate(bookingId)).thenReturn(Optional.of(collected));
    when(repo.findRefundByIdempotencyKeyForUpdate("refund-" + bookingId))
        .thenReturn(Optional.of(crashedBeforeProviderCall));
    when(repo.findRefundByIdForUpdate(refundId)).thenReturn(Optional.of(crashedBeforeProviderCall));
    when(repo.saveRefund(eq(sessionId), eq(bookingId), any()))
        .thenAnswer(inv -> inv.getArgument(2));
    when(registry.findRegisteredForReconciliation(ProviderCode.of("stripe")))
        .thenReturn(Optional.of(provider));
    when(provider.refundCharge(any(PaymentProviderPort.ProviderRefundRequest.class)))
        .thenReturn(new PaymentProviderPort.ProviderRefundOutcome(true, false, "re_123", "OK"));

    RequestRefundHandler handler =
        new RequestRefundHandler(repo, registry, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    var res =
        handler.handle(
            new RequestRefundCommand(
                bookingId, 5000L, "USD", "refund-" + bookingId, "USER_CANCEL"));

    assertEquals("CONFIRMED", res.status());
    assertEquals("re_123", res.providerRefundReference());
    verify(provider, times(1)).refundCharge(any(PaymentProviderPort.ProviderRefundRequest.class));
  }
}
