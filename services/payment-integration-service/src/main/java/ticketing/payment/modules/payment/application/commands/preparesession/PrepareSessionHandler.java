package ticketing.payment.modules.payment.application.commands.preparesession;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentSessionId;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

public final class PrepareSessionHandler {
  private final PaymentSessionRepository repository;
  private final PaymentIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public PrepareSessionHandler(
      PaymentSessionRepository repository,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public PrepareSessionResult handle(PrepareSessionCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<PaymentSession> existing =
              repository.findByBookingIdForUpdate(command.bookingId());
          if (existing.isPresent()) {
            PaymentSession s = existing.get();
            return new PrepareSessionResult(
                s.id().value(),
                s.bookingId(),
                s.initiationGateStatus().name(),
                s.collectionStatus().name(),
                true,
                s.createdAt());
          }
          PaymentSession session =
              PaymentSession.open(
                  new PaymentSessionId(idGenerator.nextId()),
                  command.bookingId(),
                  command.performanceId(),
                  command.customerId(),
                  new PaymentMoney(command.amountMinorUnits(), command.currency()),
                  command.checkoutDeadline(),
                  now);
          // CV-07: Honor pre-existing closure tombstone or closed performance payment gate!
          if (repository.findClosureTombstone(command.bookingId()).isPresent()
              || repository.isPerformanceGateClosed(command.performanceId())) {
            session.closeInitiationGate(now);
          }
          PaymentSession saved = repository.save(session);
          return new PrepareSessionResult(
              saved.id().value(),
              saved.bookingId(),
              saved.initiationGateStatus().name(),
              saved.collectionStatus().name(),
              false,
              saved.createdAt());
        });
  }
}
