package ticketing.booking.modules.booking.application.queries.listcustomerbookings;

import java.util.Objects;
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;

public final class ListCustomerBookingsHandler {
  private final BookingReadPort readPort;

  public ListCustomerBookingsHandler(BookingReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public ListCustomerBookingsResult handle(ListCustomerBookingsQuery query) {
    Objects.requireNonNull(query, "query required");
    return new ListCustomerBookingsResult(readPort.listByCustomer(query.customerId()));
  }
}
