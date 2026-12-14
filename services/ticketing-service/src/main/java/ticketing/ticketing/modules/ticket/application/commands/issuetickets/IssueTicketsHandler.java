package ticketing.ticketing.modules.ticket.application.commands.issuetickets;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.application.models.SignedQrCredential;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingMetricsPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.domain.valueobjects.AvailabilityStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.EntitlementStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-07 Ticket Issuance with multi-line basket support, ES256 signing outside DB transactions,
 * row-level lock ordering (performance_gates -> booking_entitlements), atomic inbox recording
 * inside terminal commit transactions, and post-commit retrievability verification strictly before
 * check-in close K (O-09, CV-10, CV-21, CV-22, CV-26, AUD-03, AUD-13).
 */
public final class IssueTicketsHandler {
  private final TicketingRepository repository;
  private final QrCredentialSignerPort signer;
  private final TicketingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final TicketingMetricsPort metrics;

  public IssueTicketsHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, signer, idGenerator, transactions, clock, TicketingMetricsPort.noop());
  }

  public IssueTicketsHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      TicketingMetricsPort metrics) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.signer = Objects.requireNonNull(signer, "signer required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.metrics = Objects.requireNonNull(metrics, "metrics required");
  }

  public IssueTicketsResult handle(IssueTicketsCommand command) {
    Objects.requireNonNull(command, "command required");
    List<IssueTicketsCommand.TicketLine> lines = command.effectiveLines();
    if (lines.isEmpty()) {
      throw new TicketingDomainException(
          "INVALID_QUANTITY", "At least one ticket line is required");
    }
    int totalQuantity = 0;
    for (IssueTicketsCommand.TicketLine line : lines) {
      if (line.categoryId() == null || line.quantity() <= 0 || line.lineIndex() < 0) {
        throw new TicketingDomainException(
            "INVALID_QUANTITY", "Each ticket line must have quantity > 0");
      }
      totalQuantity += line.quantity();
    }
    final int expectedQuantity = totalQuantity;
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextId();

    record PreCheck(IssueTicketsResult shortCircuit, Instant checkInClosesAt) {}

    // Tx1: Fast pre-check (respects BLOCKED tombstone, CLOSED gate, cutoff K, and idempotent
    // replay)
    PreCheck pre =
        transactions.execute(
            () -> {
              PerformanceGate gate =
                  repository
                      .findGate(command.performanceId())
                      .orElseThrow(
                          () ->
                              new TicketNotFoundException(
                                  "Performance gate not found: " + command.performanceId()));
              if (gate.gateStatus() == GateStatus.CLOSED) {
                throw new TicketingDomainException(
                    "PERFORMANCE_GATE_CLOSED", "Cannot issue tickets for closed performance gate");
              }
              if (!now.isBefore(gate.checkInClosesAt())) {
                metrics.recordIssuancePastCutoff();
                throw new TicketingDomainException(
                    "ISSUANCE_PAST_CHECKIN_CLOSE",
                    "Ticket issuance rejected at/after check-in close K " + gate.checkInClosesAt());
              }
              Optional<BookingEntitlement> existing =
                  repository.findEntitlement(command.bookingId());
              if (existing.isPresent()) {
                BookingEntitlement ent = existing.get();
                if (ent.entitlementStatus() == EntitlementStatus.BLOCKED) {
                  if (command.messageId() != null) {
                    repository.recordInboxOnce(
                        command.messageId(), "booking-service", opId, "IssueTickets", now);
                  }
                  return new PreCheck(
                      new IssueTicketsResult(
                          ent.bookingId(),
                          ent.entitlementStatus().name(),
                          ent.availabilityStatus().name(),
                          0,
                          List.of(),
                          null),
                      gate.checkInClosesAt());
                }
                if (ent.availabilityStatus() == AvailabilityStatus.AVAILABLE) {
                  if (command.messageId() != null) {
                    repository.recordInboxOnce(
                        command.messageId(), "booking-service", opId, "IssueTickets", now);
                  }
                  List<UUID> ids =
                      repository.findTicketsByBooking(command.bookingId()).stream()
                          .map(Ticket::id)
                          .toList();
                  return new PreCheck(
                      new IssueTicketsResult(
                          ent.bookingId(),
                          ent.entitlementStatus().name(),
                          ent.availabilityStatus().name(),
                          ids.size(),
                          ids,
                          ent.availableVerifiedAt()),
                      gate.checkInClosesAt());
                }
              }
              return new PreCheck(null, gate.checkInClosesAt());
            });

    if (pre.shortCircuit() != null) {
      return pre.shortCircuit();
    }

    // Step 2 (STRICTLY OUTSIDE DB TX): Generate exact multi-line ES256 signed QR credentials!
    List<Ticket> preparedTickets = new ArrayList<>(expectedQuantity);
    for (IssueTicketsCommand.TicketLine line : lines) {
      for (int ordinal = 1; ordinal <= line.quantity(); ordinal++) {
        UUID ticketId = idGenerator.nextId();
        SignedQrCredential signed =
            signer.signCredential(
                ticketId, command.bookingId(), command.performanceId(), line.categoryId(), 1);
        preparedTickets.add(
            new Ticket(
                ticketId,
                command.bookingId(),
                command.performanceId(),
                line.categoryId(),
                command.customerId(),
                line.lineIndex(),
                ordinal,
                TicketStatus.UNUSED,
                1,
                signed.keyId(),
                signed.compactJws(),
                now,
                now));
      }
    }

    // Tx2: Re-verify under shared gate lock (AUD-19) + exclusive entitlement lock so concurrent
    // issuance and check-in do not serialize on performance_gates while still fencing gate close!
    IssueTicketsResult createdOrBlocked =
        transactions.execute(
            () -> {
              PerformanceGate gate =
                  repository.findGateForShare(command.performanceId()).orElseThrow();
              Optional<BookingEntitlement> existing =
                  repository.findEntitlementForUpdate(command.bookingId());
              if (existing.isPresent()
                  && existing.get().entitlementStatus() == EntitlementStatus.BLOCKED) {
                BookingEntitlement blocked = existing.get();
                if (command.messageId() != null) {
                  repository.recordInboxOnce(
                      command.messageId(), "booking-service", opId, "IssueTickets", now);
                }
                return new IssueTicketsResult(
                    blocked.bookingId(),
                    blocked.entitlementStatus().name(),
                    blocked.availabilityStatus().name(),
                    0,
                    List.of(),
                    null);
              }
              if (gate.gateStatus() == GateStatus.CLOSED) {
                throw new TicketingDomainException(
                    "PERFORMANCE_GATE_CLOSED", "Performance gate closed before issuance commit");
              }
              BookingEntitlement ent =
                  existing.orElseGet(
                      () ->
                          repository.saveEntitlement(
                              BookingEntitlement.createIssued(
                                  command.bookingId(),
                                  command.performanceId(),
                                  command.customerId(),
                                  expectedQuantity,
                                  now)));
              List<Ticket> existingTickets = repository.findTicketsByBooking(command.bookingId());
              List<Ticket> committed =
                  existingTickets.isEmpty()
                      ? repository.saveAllTickets(preparedTickets)
                      : existingTickets;
              return new IssueTicketsResult(
                  ent.bookingId(),
                  ent.entitlementStatus().name(),
                  ent.availabilityStatus().name(),
                  committed.size(),
                  committed.stream().map(Ticket::id).toList(),
                  null);
            });

    if ("BLOCKED".equals(createdOrBlocked.entitlementStatus())) {
      return createdOrBlocked;
    }

    return verifyAndPromoteCreatedEntitlement(
        command.bookingId(),
        command.performanceId(),
        expectedQuantity,
        command.messageId(),
        opId,
        pre.checkInClosesAt());
  }

  public IssueTicketsResult verifyAndPromoteCreatedEntitlement(
      UUID bookingId,
      UUID performanceId,
      int expectedQuantity,
      UUID opId,
      Instant knownCheckInClosesAt) {
    return verifyAndPromoteCreatedEntitlement(
        bookingId, performanceId, expectedQuantity, null, opId, knownCheckInClosesAt);
  }

  /**
   * Re-runs post-commit QR verification for a CREATED entitlement and promotes to AVAILABLE before
   * check-in close K, or fails closed into BLOCKED + BookingTicketsUnavailableAfterClose if K has
   * already passed (CV-21/CV-22). Records inbox atomically inside the terminal transaction
   * (AUD-03).
   */
  public IssueTicketsResult verifyAndPromoteCreatedEntitlement(
      UUID bookingId,
      UUID performanceId,
      int expectedQuantity,
      UUID messageId,
      UUID opId,
      Instant knownCheckInClosesAt) {
    List<Ticket> retrieved = transactions.execute(() -> repository.findTicketsByBooking(bookingId));
    boolean allRetrievableAndValid = retrieved.size() == expectedQuantity && expectedQuantity > 0;
    if (allRetrievableAndValid) {
      for (Ticket t : retrieved) {
        Optional<VerifiedQrCredential> verified = signer.verifyCredential(t.credentialJws());
        if (verified.isEmpty() || !verified.get().ticketId().equals(t.id())) {
          allRetrievableAndValid = false;
          break;
        }
      }
    }
    final boolean verifiedRetrievable = allRetrievableAndValid;
    Instant verifiedAt = clock.instant();
    return transactions.execute(
        () -> {
          PerformanceGate gate = repository.findGateForShare(performanceId).orElse(null);
          Instant closesAt = gate != null ? gate.checkInClosesAt() : knownCheckInClosesAt;
          BookingEntitlement ent = repository.findEntitlementForUpdate(bookingId).orElseThrow();
          if (ent.entitlementStatus() == EntitlementStatus.BLOCKED) {
            if (messageId != null) {
              repository.recordInboxOnce(
                  messageId, "booking-service", opId, "IssueTickets", verifiedAt);
            }
            return new IssueTicketsResult(
                ent.bookingId(),
                ent.entitlementStatus().name(),
                ent.availabilityStatus().name(),
                0,
                List.of(),
                null);
          }
          if (ent.availabilityStatus() == AvailabilityStatus.AVAILABLE) {
            if (messageId != null) {
              repository.recordInboxOnce(
                  messageId, "booking-service", opId, "IssueTickets", verifiedAt);
            }
            return new IssueTicketsResult(
                ent.bookingId(),
                ent.entitlementStatus().name(),
                ent.availabilityStatus().name(),
                retrieved.size(),
                retrieved.stream().map(Ticket::id).toList(),
                ent.availableVerifiedAt());
          }
          if (closesAt != null && !verifiedAt.isBefore(closesAt)) {
            repository.blockUnusedTicketsByBooking(bookingId, verifiedAt);
            ent.blockIrreversibly("ISSUANCE_MISSED_CHECKIN_CLOSE_K", verifiedAt);
            BookingEntitlement saved = repository.saveEntitlement(ent);
            if (messageId != null) {
              repository.recordInboxOnce(
                  messageId, "booking-service", opId, "IssueTickets", verifiedAt);
            }
            metrics.recordIssuancePastCutoff();
            repository.enqueueOutbox(
                idGenerator.nextId(),
                "BookingEntitlement",
                saved.bookingId(),
                saved.version(),
                "BookingTicketsUnavailableAfterClose",
                "SQS",
                "booking.commands.fifo",
                "booking:" + saved.bookingId(),
                opId,
                "{\"bookingId\":\""
                    + saved.bookingId()
                    + "\",\"resultType\":\"UNAVAILABLE_AFTER_CLOSE\"}",
                verifiedAt);
            repository.enqueueOutbox(
                idGenerator.nextId(),
                "BookingEntitlement",
                saved.bookingId(),
                saved.version(),
                "EntitlementBlocked",
                "KAFKA",
                "ticketing.entitlement.events.v1",
                saved.bookingId().toString(),
                opId,
                "{\"eventType\":\"EntitlementBlocked\",\"bookingId\":\""
                    + saved.bookingId()
                    + "\",\"performanceId\":\""
                    + saved.performanceId()
                    + "\",\"customerId\":\""
                    + saved.customerId()
                    + "\",\"entitlementStatus\":\"BLOCKED\",\"availabilityStatus\":\""
                    + saved.availabilityStatus().name()
                    + "\",\"sourceVersion\":"
                    + (saved.version() + 1L)
                    + ",\"occurredAt\":\""
                    + verifiedAt
                    + "\"}",
                verifiedAt);
            return new IssueTicketsResult(
                saved.bookingId(),
                saved.entitlementStatus().name(),
                saved.availabilityStatus().name(),
                0,
                List.of(),
                null);
          }
          if (!verifiedRetrievable || closesAt == null) {
            return new IssueTicketsResult(
                ent.bookingId(),
                ent.entitlementStatus().name(),
                ent.availabilityStatus().name(),
                retrieved.size(),
                retrieved.stream().map(Ticket::id).toList(),
                null);
          }
          ent.markVerifiedAvailable(verifiedAt, closesAt, verifiedAt);
          BookingEntitlement saved = repository.saveEntitlement(ent);
          if (messageId != null) {
            repository.recordInboxOnce(
                messageId, "booking-service", opId, "IssueTickets", verifiedAt);
          }
          metrics.recordCredentialsVerifiedAvailable();
          repository.enqueueOutbox(
              idGenerator.nextId(),
              "BookingEntitlement",
              saved.bookingId(),
              saved.version(),
              "BookingTicketsAvailable",
              "SQS",
              "booking.commands.fifo",
              "booking:" + saved.bookingId(),
              opId,
              "{\"bookingId\":\""
                  + saved.bookingId()
                  + "\",\"resultType\":\"AVAILABLE\",\"availableVerifiedAt\":\""
                  + verifiedAt
                  + "\"}",
              verifiedAt);
          repository.enqueueOutbox(
              idGenerator.nextId(),
              "BookingEntitlement",
              saved.bookingId(),
              saved.version(),
              "EntitlementVerifiedAvailable",
              "KAFKA",
              "ticketing.entitlement.events.v1",
              saved.bookingId().toString(),
              opId,
              "{\"eventType\":\"EntitlementVerifiedAvailable\",\"bookingId\":\""
                  + saved.bookingId()
                  + "\",\"performanceId\":\""
                  + saved.performanceId()
                  + "\",\"customerId\":\""
                  + saved.customerId()
                  + "\",\"entitlementStatus\":\"ISSUED\",\"availabilityStatus\":\"AVAILABLE\",\"availableVerifiedAt\":\""
                  + verifiedAt
                  + "\",\"sourceVersion\":"
                  + (saved.version() + 1L)
                  + ",\"occurredAt\":\""
                  + verifiedAt
                  + "\"}",
              verifiedAt);
          return new IssueTicketsResult(
              saved.bookingId(),
              saved.entitlementStatus().name(),
              saved.availabilityStatus().name(),
              retrieved.size(),
              retrieved.stream().map(Ticket::id).toList(),
              saved.availableVerifiedAt());
        });
  }
}
