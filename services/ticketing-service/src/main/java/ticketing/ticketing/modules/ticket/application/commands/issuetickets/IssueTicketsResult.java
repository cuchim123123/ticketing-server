package ticketing.ticketing.modules.ticket.application.commands.issuetickets;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record IssueTicketsResult(
    UUID bookingId,
    String entitlementStatus,
    String availabilityStatus,
    int issuedTicketCount,
    List<UUID> ticketIds,
    Instant availableVerifiedAt) {
  public IssueTicketsResult {
    ticketIds = List.copyOf(ticketIds);
  }
}
