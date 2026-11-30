package ticketing.ticketing.modules.ticket.presentation.http.issuetickets;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record IssueTicketsResponse(
    UUID bookingId,
    String entitlementStatus,
    String availabilityStatus,
    int issuedTicketCount,
    List<UUID> ticketIds,
    Instant availableVerifiedAt) {
  public IssueTicketsResponse {
    ticketIds = List.copyOf(ticketIds);
  }
}
