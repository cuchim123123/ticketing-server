package ticketing.ticketing.modules.ticket.application.commands.redeemticket;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.valueobjects.EntitlementStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-07 Atomic Online Single-Use Check-In Handler (CV-11). Verifies ES256 JWS signature outside DB
 * tx, then inside TransactionRunner checks authoritative gate OPEN & check-in window, checks
 * entitlement ACTIVE, and executes an atomic UNUSED -> USED conditional transition + unique
 * check-in row insert. Under concurrent scans of the same QR, AT MOST ONE returns ADMITTED.
 */
public final class RedeemTicketHandler {
  private final TicketingRepository repository;
  private final QrCredentialSignerPort signer;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RedeemTicketHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.signer = Objects.requireNonNull(signer, "signer required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public RedeemTicketResult handle(RedeemTicketCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    if (command.credentialJws() == null || command.credentialJws().isBlank()) {
      return new RedeemTicketResult(
          false, "INVALID_SIGNATURE", null, null, command.performanceId(), now);
    }

    // Step 1 (OUTSIDE DB TX): Verify ES256 signature & parse credential claims
    Optional<VerifiedQrCredential> verifiedOpt = signer.verifyCredential(command.credentialJws());
    if (verifiedOpt.isEmpty()) {
      return new RedeemTicketResult(
          false, "INVALID_SIGNATURE", null, null, command.performanceId(), now);
    }
    VerifiedQrCredential cred = verifiedOpt.get();
    if (command.performanceId() != null && !command.performanceId().equals(cred.performanceId())) {
      return new RedeemTicketResult(
          false, "WRONG_PERFORMANCE", cred.ticketId(), cred.bookingId(), cred.performanceId(), now);
    }

    // Step 2 (INSIDE DB TX): Authoritative gate + entitlement + atomic UNUSED -> USED transition
    return transactions.execute(
        () -> {
          Optional<PerformanceGate> gateOpt = repository.findGate(cred.performanceId());
          if (gateOpt.isEmpty()) {
            return new RedeemTicketResult(
                false,
                "GATE_NOT_CONFIGURED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          PerformanceGate gate = gateOpt.get();
          if (gate.gateStatus() == GateStatus.CLOSED) {
            return new RedeemTicketResult(
                false,
                "PERFORMANCE_CANCELLED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          if (!gate.isCheckInOpenAt(now)) {
            return new RedeemTicketResult(
                false,
                "CHECKIN_WINDOW_CLOSED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          Optional<BookingEntitlement> entOpt = repository.findEntitlement(cred.bookingId());
          if (entOpt.isEmpty() || entOpt.get().entitlementStatus() == EntitlementStatus.BLOCKED) {
            return new RedeemTicketResult(
                false,
                "ENTITLEMENT_BLOCKED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          Optional<Ticket> ticketOpt = repository.findTicketById(cred.ticketId());
          if (ticketOpt.isEmpty()) {
            return new RedeemTicketResult(
                false,
                "TICKET_NOT_FOUND",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          Ticket ticket = ticketOpt.get();
          if (ticket.credentialVersion() != cred.credentialVersion()) {
            return new RedeemTicketResult(
                false,
                "STALE_CREDENTIAL_VERSION",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          if (ticket.status() == TicketStatus.BLOCKED) {
            return new RedeemTicketResult(
                false,
                "TICKET_BLOCKED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          if (ticket.status() == TicketStatus.USED) {
            return new RedeemTicketResult(
                false,
                "ALREADY_USED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          boolean won =
              repository.markTicketUsedAtomically(
                  ticket.id(), cred.performanceId(), command.gateOperatorId(), now);
          if (!won) {
            return new RedeemTicketResult(
                false,
                "ALREADY_USED",
                cred.ticketId(),
                cred.bookingId(),
                cred.performanceId(),
                now);
          }
          return new RedeemTicketResult(
              true, "ADMITTED", cred.ticketId(), cred.bookingId(), cred.performanceId(), now);
        });
  }
}
