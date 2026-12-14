package ticketing.ticketing.modules.ticket.application.commands.registerperformancegate;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

public final class RegisterPerformanceGateHandler {
  private final TicketingRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RegisterPerformanceGateHandler(
      TicketingRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public RegisterPerformanceGateResult handle(RegisterPerformanceGateCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          if (command.messageId() != null) {
            boolean fresh =
                repository.recordInboxOnce(
                    command.messageId(),
                    "event-catalog-service",
                    command.operationId() != null ? command.operationId() : command.messageId(),
                    "RegisterPerformanceGate",
                    now);
            if (!fresh) {
              PerformanceGate existing = repository.findGate(command.performanceId()).orElse(null);
              if (existing != null) {
                return new RegisterPerformanceGateResult(
                    existing.performanceId(),
                    existing.gateStatus().name(),
                    existing.checkInOpensAt(),
                    existing.checkInClosesAt(),
                    existing.updatedAt());
              }
            }
          }
          Optional<PerformanceGate> existingGate =
              repository.findGateForUpdate(command.performanceId());
          if (existingGate.isPresent() && existingGate.get().gateStatus() == GateStatus.CLOSED) {
            PerformanceGate closed = existingGate.get();
            return new RegisterPerformanceGateResult(
                closed.performanceId(),
                closed.gateStatus().name(),
                closed.checkInOpensAt(),
                closed.checkInClosesAt(),
                closed.updatedAt());
          }
          PerformanceGate gate =
              existingGate
                  .map(
                      existing -> {
                        existing.updatePolicy(
                            command.checkInOpensAt(),
                            command.checkInClosesAt(),
                            command.cancellationEnabled(),
                            command.cancellationDeadline(),
                            now);
                        return existing;
                      })
                  .orElseGet(
                      () ->
                          new PerformanceGate(
                              command.performanceId(),
                              GateStatus.OPEN,
                              command.checkInOpensAt(),
                              command.checkInClosesAt(),
                              command.cancellationEnabled(),
                              command.cancellationDeadline(),
                              0L,
                              now));
          PerformanceGate saved = repository.saveGate(gate);
          return new RegisterPerformanceGateResult(
              saved.performanceId(),
              saved.gateStatus().name(),
              saved.checkInOpensAt(),
              saved.checkInClosesAt(),
              saved.updatedAt());
        });
  }
}
