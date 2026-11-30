package ticketing.ticketing.modules.ticket.application.commands.closeperformancegate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus;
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
          PerformanceGate gate =
              repository
                  .findGateForUpdate(command.performanceId())
                  .orElseThrow(
                      () ->
                          new TicketNotFoundException(
                              "Performance gate not found: " + command.performanceId()));
          gate.closeGate(now);
          PerformanceGate savedGate = repository.saveGate(gate);
          List<BookingEntitlement> entitlements =
              repository.findEntitlementsByPerformance(command.performanceId());
          int blockedTickets = 0;
          for (BookingEntitlement e : entitlements) {
            e.blockIrreversibly(reason, now);
            repository.saveEntitlement(e);
            List<Ticket> tickets = repository.findTicketsByBooking(e.bookingId());
            for (Ticket t : tickets) {
              if (t.status() == TicketStatus.UNUSED) {
                t.block(now);
                blockedTickets++;
              }
            }
            if (!tickets.isEmpty()) {
              repository.saveAllTickets(tickets);
            }
          }
          repository.enqueueOutbox(
              idGenerator.nextId(),
              "PerformanceGate",
              savedGate.performanceId(),
              savedGate.version(),
              "PerformanceGateClosed",
              "KAFKA",
              "ticketing.events",
              savedGate.performanceId().toString(),
              opId,
              "{\"performanceId\":\"" + savedGate.performanceId() + "\",\"gateStatus\":\"CLOSED\"}",
              now);
          return new ClosePerformanceGateResult(
              savedGate.performanceId(),
              savedGate.gateStatus().name(),
              entitlements.size(),
              blockedTickets,
              savedGate.updatedAt());
        });
  }
}
