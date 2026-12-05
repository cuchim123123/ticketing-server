package ticketing.ticketing.modules.ticket.application.queries.getticketcredential;

import java.time.Clock;
import java.util.Objects;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketAccessDeniedException;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.application.models.TicketCredentialView;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;

public final class GetTicketCredentialHandler {
  private final TicketReadPort readPort;
  private final Clock clock;

  public GetTicketCredentialHandler(TicketReadPort readPort, Clock clock) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public GetTicketCredentialResult handle(GetTicketCredentialQuery query) {
    Objects.requireNonNull(query, "query required");
    TicketCredentialView view =
        readPort
            .findCredentialByTicketId(query.ticketId())
            .orElseThrow(
                () -> new TicketNotFoundException("Ticket not found: " + query.ticketId()));
    if (!view.customerId().equals(query.requesterId())) {
      throw new TicketAccessDeniedException("Ticket belongs to another customer");
    }
    if (!"ACTIVE".equals(view.entitlementStatus()) || "BLOCKED".equals(view.status())) {
      throw new TicketingDomainException(
          "CREDENTIAL_UNAVAILABLE_BLOCKED", "Credential unavailable because ticket is BLOCKED");
    }
    if (!"AVAILABLE".equals(view.availabilityStatus())) {
      throw new TicketingDomainException(
          "CREDENTIAL_NOT_YET_AVAILABLE",
          "Ticket credential is not yet verified AVAILABLE for customer retrieval");
    }
    if (!"OPEN".equals(view.gateStatus())) {
      throw new TicketingDomainException(
          "PERFORMANCE_GATE_CLOSED", "Credential unavailable because performance gate is CLOSED");
    }
    if (view.checkInClosesAt() != null && !clock.instant().isBefore(view.checkInClosesAt())) {
      throw new TicketingDomainException(
          "CHECKIN_WINDOW_CLOSED", "Credential unavailable after check-in close cutoff");
    }
    return new GetTicketCredentialResult(view);
  }
}
