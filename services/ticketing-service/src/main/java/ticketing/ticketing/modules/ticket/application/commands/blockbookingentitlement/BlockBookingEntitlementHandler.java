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
 * CV-26, ISS-008, ISS-009). Locks performance_gates -> booking_entitlements in deterministic order,
 * enforces mutual exclusion with RedeemTicket via conditional bulk UNUSED -> BLOCKED update, and
 * idempotently emits BookingEntitlementBlocked even when the entitlement was already BLOCKED by a
 * prior performance gate closure (preventing organizer-cancellation paid-refund deadlocks).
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
              repository.findEntitlementForUpdate(command.bookingId());
          if (command.messageId() != null) {
            boolean fresh =
                repository.recordInboxOnce(
                    command.messageId(), "booking-service", opId, "BlockBookingEntitlement", now);
            if (!fresh && existingOpt.isPresent()) {
              BookingEntitlement already = existingOpt.get();
              return new BlockBookingEntitlementResult(
                  already.bookingId(),
                  already.entitlementStatus().name(),
                  already.expectedQuantity() == 0,
                  0,
                  already.updatedAt());
            }
          }
          if (existingOpt.isPresent()
              && existingOpt.get().entitlementStatus() == EntitlementStatus.BLOCKED) {
            // ISS-008: Re-emit BookingEntitlementBlocked idempotently so organizer cancellation
            // paid bookings whose entitlements were already blocked by ClosePerformanceGate can
            // proceed cleanly to RequestFullRefund without deadlocking!
            BookingEntitlement already = existingOpt.get();
            boolean preTombstone = already.expectedQuantity() == 0;
            enqueueBlockedReply(already, preTombstone, opId, now);
            return new BlockBookingEntitlementResult(
                already.bookingId(),
                already.entitlementStatus().name(),
                preTombstone,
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
            int expectedUnused =
                (int) tickets.stream().filter(t -> t.status() == TicketStatus.UNUSED).count();
            if (expectedUnused > 0) {
              blockedCount = repository.blockUnusedTicketsByBooking(command.bookingId(), now);
              if ("ORDINARY".equals(cancelType) && blockedCount != expectedUnused) {
                throw new TicketingDomainException(
                    "TICKET_ALREADY_USED",
                    "Ordinary cancellation rejected because a ticket was redeemed concurrently");
              }
            }
            entitlement.blockIrreversibly(reason, now);
            entitlement = repository.saveEntitlement(entitlement);
          }
          enqueueBlockedReply(entitlement, preIssuanceTombstone, opId, now);
          return new BlockBookingEntitlementResult(
              entitlement.bookingId(),
              entitlement.entitlementStatus().name(),
              preIssuanceTombstone,
              blockedCount,
              entitlement.updatedAt());
        });
  }

  private void enqueueBlockedReply(
      BookingEntitlement entitlement, boolean preIssuanceTombstone, UUID opId, Instant now) {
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
    repository.enqueueOutbox(
        idGenerator.nextId(),
        "BookingEntitlement",
        entitlement.bookingId(),
        entitlement.version(),
        "EntitlementBlocked",
        "KAFKA",
        "ticketing.entitlement.events.v1",
        entitlement.bookingId().toString(),
        opId,
        "{\"eventType\":\"EntitlementBlocked\",\"bookingId\":\""
            + entitlement.bookingId()
            + "\",\"performanceId\":\""
            + entitlement.performanceId()
            + "\",\"customerId\":\""
            + entitlement.customerId()
            + "\",\"entitlementStatus\":\"BLOCKED\",\"preIssuanceTombstone\":"
            + preIssuanceTombstone
            + ",\"sourceVersion\":"
            + (entitlement.version() + 1L)
            + ",\"occurredAt\":\""
            + now
            + "\"}",
        now);
  }
}
