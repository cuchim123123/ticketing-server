package ticketing.ticketing.modules.ticket.presentation.http.issuetickets;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.util.List;
import java.util.UUID;

public record IssueTicketsRequest(
    @NotNull UUID performanceId,
    UUID categoryId,
    @NotNull UUID customerId,
    Integer quantity,
    List<@Valid TicketLineRequest> lines,
    UUID messageId,
    UUID operationId) {

  public IssueTicketsRequest {
    lines = lines == null ? List.of() : List.copyOf(lines);
  }

  public record TicketLineRequest(
      @Min(0) int lineIndex, @NotNull UUID categoryId, @Min(1) int quantity) {}
}
