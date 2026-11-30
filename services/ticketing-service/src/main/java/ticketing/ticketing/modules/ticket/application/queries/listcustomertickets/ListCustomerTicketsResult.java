package ticketing.ticketing.modules.ticket.application.queries.listcustomertickets;

import java.util.List;
import ticketing.ticketing.modules.ticket.application.models.TicketSummary;

public record ListCustomerTicketsResult(List<TicketSummary> tickets) {
  public ListCustomerTicketsResult {
    tickets = List.copyOf(tickets);
  }
}
