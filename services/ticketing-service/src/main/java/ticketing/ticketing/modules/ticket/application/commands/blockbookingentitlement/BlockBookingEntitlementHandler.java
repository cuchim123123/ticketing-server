package ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.domain.valueobjects.EntitlementStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-06 Authoritative Cancellation Acceptance & Irreversible Entitlement Block (CV-10, CV-25,
 * CV-26). Locks performance gate row, validates authority time < cancellationDeadline for ordinary
 * cancellation, writes an irreversible BLOCKED tombstone even BEFORE tickets are issued, and blocks
 * any existing unused tickets.
 */
public final class BlockBookingEntitlementHandler {
  private final TicketingRepository repository;
  private final TicketingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public BlockBookingEntitlementHandler(
      TicketingRepository repository,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public BlockBookingEntitlementResult handle(BlockBookingEntitlementCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String cancelType =
        command.cancellationType() == null
            ? "ORDINARY"
            : command.cancellationType().trim().toUpperCase(Locale.ROOT);
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? cancelType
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
          Optional<BookingEntitlement> existingOpt =
              repository.findEntitlement(command.bookingId());
          if (existingOpt.isPresent()
              && existingOpt.get().entitlementStatus() == EntitlementStatus.BLOCKED) {
            BookingEntitlement already = existingOpt.get();
            return new BlockBookingEntitlementResult(
                already.bookingId(),
                already.entitlementStatus().name(),
                already.expectedQuantity() == 0,
                0,
                already.updatedAt());
          }
          if ("ORDINARY".equals(cancelType) && !gate.canAcceptOrdinaryCancellationAt(now)) {
            throw new TicketingDomainException(
                "CANCELLATION_DEADLINE_PASSED",
                "Ordinary cancellation cannot be accepted at/after deadline "
                    + gate.cancellationDeadline());
          }
          boolean preIssuanceTombstone = existingOpt.isEmpty();
          BookingEntitlement entitlement;
          int blockedCount = 0;
          if (preIssuanceTombstone) {
            entitlement =
                BookingEntitlement.createBlockedTombstone(
                    command.bookingId(),
                    command.performanceId(),
                    command.customerId(),
                    reason,
                    now);
            entitlement = repository.saveEntitlement(entitlement);
          } else {
            entitlement = existingOpt.get();
            List<Ticket> tickets = repository.findTicketsByBooking(command.bookingId());
            if ("ORDINARY".equals(cancelType)
                && tickets.stream().anyMatch(t -> t.status() == TicketStatus.USED)) {
              throw new TicketingDomainException(
                  "TICKET_ALREADY_USED",
                  "Ordinary cancellation rejected because at least one ticket was already redeemed");
            }
            for (Ticket t : tickets) {
              if (t.status() == TicketStatus.UNUSED) {
                t.block(now);
                blockedCount++;
              }
            }
            if (!tickets.isEmpty()) {
              repository.saveAllTickets(tickets);
            }
            entitlement.blockIrreversibly(reason, now);
            entitlement = repository.saveEntitlement(entitlement);
          }
          repository.enqueueOutbox(
              idGenerator.nextId(),
              "BookingEntitlement",
              entitlement.bookingId(),
              entitlement.version(),
              "BookingEntitlementBlocked",
              "SQS",
              "booking.commands.fifo",
              "booking:" + entitlement.bookingId(),
              opId,
              "{\"bookingId\":\""
                  + entitlement.bookingId()
                  + "\",\"resultType\":\"BLOCKED\",\"preIssuanceTombstone\":"
                  + preIssuanceTombstone
                  + "}",
              now);
          return new BlockBookingEntitlementResult(
              entitlement.bookingId(),
              entitlement.entitlementStatus().name(),
              preIssuanceTombstone,
              blockedCount,
              entitlement.updatedAt());
        });
  }
}
