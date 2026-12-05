package ticketing.ticketing.modules.ticket.presentation.http.issuetickets;

import jakarta.validation.Valid;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsCommand;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsResult;

@RestController
public final class IssueTicketsController {
  private final IssueTicketsHandler handler;

  public IssueTicketsController(IssueTicketsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/issue-tickets")
  public ResponseEntity<IssueTicketsResponse> issue(
      @PathVariable UUID bookingId, @Valid @RequestBody IssueTicketsRequest request) {
    List<IssueTicketsCommand.TicketLine> lines =
        request.lines().stream()
            .map(
                l ->
                    new IssueTicketsCommand.TicketLine(l.lineIndex(), l.categoryId(), l.quantity()))
            .toList();
    int qty = request.quantity() != null ? request.quantity() : 0;
    IssueTicketsResult res =
        handler.handle(
            new IssueTicketsCommand(
                bookingId,
                request.performanceId(),
                request.categoryId(),
                request.customerId(),
                qty,
                lines,
                request.messageId(),
                request.operationId()));
    return ResponseEntity.ok(
        new IssueTicketsResponse(
            res.bookingId(),
            res.entitlementStatus(),
            res.availabilityStatus(),
            res.issuedTicketCount(),
            res.ticketIds(),
            res.availableVerifiedAt()));
  }
}
