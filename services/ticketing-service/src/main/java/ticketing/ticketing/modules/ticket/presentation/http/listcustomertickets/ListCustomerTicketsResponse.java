package ticketing.ticketing.modules.ticket.presentation.http.listcustomertickets;

import java.util.List;
import ticketing.ticketing.modules.ticket.application.models.TicketSummary;

public record ListCustomerTicketsResponse(List<TicketSummary> tickets) {
  public ListCustomerTicketsResponse {
    tickets = List.copyOf(tickets);
  }
}
