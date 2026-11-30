package ticketing.ticketing.modules.ticket.application.queries.getticketcredential;

import java.util.Objects;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketAccessDeniedException;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.application.models.TicketCredentialView;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;

public final class GetTicketCredentialHandler {
  private final TicketReadPort readPort;

  public GetTicketCredentialHandler(TicketReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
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
    return new GetTicketCredentialResult(view);
  }
}
