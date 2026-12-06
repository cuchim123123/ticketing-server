package ticketing.ticketing.modules.ticket.application.commands.closeperformancegate;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

public final class ClosePerformanceGateHandler {
  private final TicketingRepository repository;
  private final TicketingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ClosePerformanceGateHandler(
      TicketingRepository repository,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ClosePerformanceGateResult handle(ClosePerformanceGateCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "ORGANIZER_CANCELLED"
            : command.reason().trim();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextId();
    return transactions.execute(
        () -> {
          Optional<PerformanceGate> gateOpt = repository.findGateForUpdate(command.performanceId());
          if (command.messageId() != null) {
            boolean fresh =
                repository.recordInboxOnce(
                    command.messageId(),
                    "event-catalog-service",
                    opId,
                    "ClosePerformanceGate",
                    now);
            if (!fresh && gateOpt.isPresent()) {
              PerformanceGate existing = gateOpt.get();
              return new ClosePerformanceGateResult(
                  existing.performanceId(),
                  existing.gateStatus().name(),
                  0,
                  0,
                  existing.updatedAt());
            }
          }
          PerformanceGate gate;
          if (gateOpt.isPresent()) {
            gate = gateOpt.get();
            gate.closeGate(now);
          } else {
            // Cancellation barrier arrived for a performance whose gate had not yet opened:
            // persist a permanently CLOSED gate tombstone so late registration/issuance stays
            // blocked.
            gate =
                new PerformanceGate(
                    command.performanceId(),
                    GateStatus.CLOSED,
                    now,
                    now.plusSeconds(1L),
                    false,
                    null,
                    0L,
                    now);
          }
          PerformanceGate savedGate = repository.saveGate(gate);
          int blockedEntitlements =
              repository.blockActiveEntitlementsByPerformance(command.performanceId(), reason, now);
          int blockedTickets =
              repository.blockUnusedTicketsByPerformance(command.performanceId(), now);
          repository.enqueueOutbox(
              idGenerator.nextId(),
              "PerformanceGate",
              savedGate.performanceId(),
              savedGate.version(),
              "PerformanceGateClosed",
              "KAFKA",
              "ticketing.entitlement.events.v1",
              savedGate.performanceId().toString(),
              opId,
              "{\"performanceId\":\"" + savedGate.performanceId() + "\",\"gateStatus\":\"CLOSED\"}",
              now);
          return new ClosePerformanceGateResult(
              savedGate.performanceId(),
              savedGate.gateStatus().name(),
              blockedEntitlements,
              blockedTickets,
              savedGate.updatedAt());
        });
  }
}
