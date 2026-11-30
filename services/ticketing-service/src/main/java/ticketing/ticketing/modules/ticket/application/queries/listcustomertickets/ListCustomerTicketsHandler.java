package ticketing.ticketing.modules.ticket.application.queries.listcustomertickets;

import java.util.Objects;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;

public final class ListCustomerTicketsHandler {
  private final TicketReadPort readPort;

  public ListCustomerTicketsHandler(TicketReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public ListCustomerTicketsResult handle(ListCustomerTicketsQuery query) {
    Objects.requireNonNull(query, "query required");
    return new ListCustomerTicketsResult(readPort.listByCustomer(query.customerId()));
  }
}
