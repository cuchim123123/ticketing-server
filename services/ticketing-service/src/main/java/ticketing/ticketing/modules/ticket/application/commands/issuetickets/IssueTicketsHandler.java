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
 * ADR-07 Ticket Issuance with ES256 Signing Outside DB Transactions & Post-Commit Retrievability
 * Verification (O-09, CV-10, CV-21, CV-22, CV-26). Never overwrites a pre-issuance BLOCKED
 * tombstone; rejects issuance at/after check-in close K; signs compact ES256 JWS credentials
 * outside TransactionRunner; commits exact cardinality; performs post-commit verification probe
 * before marking AVAILABLE strictly before K.
 */
public final class IssueTicketsHandler {
  private final TicketingRepository repository;
  private final QrCredentialSignerPort signer;
  private final TicketingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public IssueTicketsHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.signer = Objects.requireNonNull(signer, "signer required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public IssueTicketsResult handle(IssueTicketsCommand command) {
    Objects.requireNonNull(command, "command required");
    if (command.quantity() <= 0) {
      throw new TicketingDomainException("INVALID_QUANTITY", "quantity must be > 0");
    }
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
                throw new TicketingDomainException(
                    "ISSUANCE_PAST_CHECKIN_CLOSE",
                    "Ticket issuance rejected at/after check-in close K " + gate.checkInClosesAt());
              }
              Optional<BookingEntitlement> existing =
                  repository.findEntitlement(command.bookingId());
              if (existing.isPresent()) {
                BookingEntitlement ent = existing.get();
                if (ent.entitlementStatus() == EntitlementStatus.BLOCKED) {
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

    // Step 2 (STRICTLY OUTSIDE DB TX): Generate exact cardinality of ES256 signed QR credentials!
    List<Ticket> preparedTickets = new ArrayList<>(command.quantity());
    for (int ordinal = 1; ordinal <= command.quantity(); ordinal++) {
      UUID ticketId = idGenerator.nextId();
      SignedQrCredential signed =
          signer.signCredential(
              ticketId, command.bookingId(), command.performanceId(), command.categoryId(), 1);
      preparedTickets.add(
          new Ticket(
              ticketId,
              command.bookingId(),
              command.performanceId(),
              command.categoryId(),
              command.customerId(),
              0,
              ordinal,
              TicketStatus.UNUSED,
              1,
              signed.keyId(),
              signed.compactJws(),
              now,
              now));
    }

    // Tx2: Re-verify under gate lock that no concurrent BLOCKED tombstone landed; commit CREATED!
    IssueTicketsResult createdOrBlocked =
        transactions.execute(
            () -> {
              PerformanceGate gate =
                  repository.findGateForUpdate(command.performanceId()).orElseThrow();
              Optional<BookingEntitlement> existing =
                  repository.findEntitlement(command.bookingId());
              if (existing.isPresent()
                  && existing.get().entitlementStatus() == EntitlementStatus.BLOCKED) {
                BookingEntitlement blocked = existing.get();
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
                                  command.quantity(),
                                  now)));
              List<Ticket> committed =
                  repository.findTicketsByBooking(command.bookingId()).isEmpty()
                      ? repository.saveAllTickets(preparedTickets)
                      : repository.findTicketsByBooking(command.bookingId());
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

    // Step 3 (OUTSIDE DB TX): Post-commit retrievability & cryptographic verification probe (O-09!)
    List<Ticket> retrieved =
        transactions.execute(() -> repository.findTicketsByBooking(command.bookingId()));
    boolean allRetrievableAndValid = retrieved.size() == command.quantity();
    if (allRetrievableAndValid) {
      for (Ticket t : retrieved) {
        Optional<VerifiedQrCredential> verified = signer.verifyCredential(t.credentialJws());
        if (verified.isEmpty() || !verified.get().ticketId().equals(t.id())) {
          allRetrievableAndValid = false;
          break;
        }
      }
    }
    if (!allRetrievableAndValid) {
      return createdOrBlocked;
    }

    Instant verifiedAt = clock.instant();
    // Tx3: Promote CREATED -> AVAILABLE strictly before K and enqueue BookingTicketsAvailable!
    return transactions.execute(
        () -> {
          BookingEntitlement ent = repository.findEntitlement(command.bookingId()).orElseThrow();
          if (ent.entitlementStatus() == EntitlementStatus.BLOCKED) {
            return new IssueTicketsResult(
                ent.bookingId(),
                ent.entitlementStatus().name(),
                ent.availabilityStatus().name(),
                0,
                List.of(),
                null);
          }
          ent.markVerifiedAvailable(verifiedAt, pre.checkInClosesAt(), verifiedAt);
          BookingEntitlement saved = repository.saveEntitlement(ent);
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
          return new IssueTicketsResult(
              saved.bookingId(),
              saved.entitlementStatus().name(),
              saved.availabilityStatus().name(),
              createdOrBlocked.issuedTicketCount(),
              createdOrBlocked.ticketIds(),
              saved.availableVerifiedAt());
        });
  }
}
