package ticketing.payment.modules.payment.application.commands.closeinitiationgate;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentClosureTombstone;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

public final class CloseInitiationGateHandler {
  private final PaymentSessionRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CloseInitiationGateHandler(
      PaymentSessionRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public CloseInitiationGateResult handle(CloseInitiationGateCommand cmd) {
    Objects.requireNonNull(cmd, "command required");
    Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
    String reason =
        cmd.reason() == null || cmd.reason().isBlank() ? "BOOKING_CLOSED" : cmd.reason().trim();
    return transactions.execute(
        () -> {
          PaymentClosureTombstone tombstone =
              repository
                  .findClosureTombstone(cmd.bookingId())
                  .orElseGet(
                      () ->
                          repository.saveClosureTombstone(
                              new PaymentClosureTombstone(cmd.bookingId(), reason, now)));

          Optional<PaymentSession> existing = repository.findByBookingIdForUpdate(cmd.bookingId());
          if (existing.isEmpty()) {
            // INV-012: Absent session + durable closure tombstone means zero payment attempts exist
            // and late initiation is permanently blocked -> safe for unpaid release.
            return new CloseInitiationGateResult(
                cmd.bookingId(), false, true, tombstone.closedReason(), tombstone.closedAt());
          }
          PaymentSession session = existing.get();
          session.closeInitiationGate(now);
          PaymentSession saved = repository.save(session);
          return new CloseInitiationGateResult(
              cmd.bookingId(),
              true,
              saved.isSafeForUnpaidRelease(),
              tombstone.closedReason(),
              tombstone.closedAt());
        });
  }
}
