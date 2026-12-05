package ticketing.ticketing.modules.ticket.application.commands.issuetickets;

import java.util.List;
import java.util.UUID;

public record IssueTicketsCommand(
    UUID bookingId,
    UUID performanceId,
    UUID categoryId,
    UUID customerId,
    int quantity,
    List<TicketLine> lines,
    UUID messageId,
    UUID operationId) {

  public IssueTicketsCommand {
    lines = lines == null ? List.of() : List.copyOf(lines);
  }

  public IssueTicketsCommand(
      UUID bookingId,
      UUID performanceId,
      UUID categoryId,
      UUID customerId,
      int quantity,
      UUID messageId,
      UUID operationId) {
    this(
        bookingId,
        performanceId,
        categoryId,
        customerId,
        quantity,
        List.of(),
        messageId,
        operationId);
  }

  public List<TicketLine> effectiveLines() {
    if (!lines.isEmpty()) {
      return lines;
    }
    if (categoryId == null || quantity <= 0) {
      return List.of();
    }
    return List.of(new TicketLine(0, categoryId, quantity));
  }

  public int totalQuantity() {
    return effectiveLines().stream().mapToInt(TicketLine::quantity).sum();
  }

  public record TicketLine(int lineIndex, UUID categoryId, int quantity) {}
}
