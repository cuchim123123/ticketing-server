package ticketing.booking.modules.booking.application.queries.listcustomerbookings;

import java.util.List;
import ticketing.booking.modules.booking.application.models.BookingSummary;

public record ListCustomerBookingsResult(List<BookingSummary> bookings) {
  public ListCustomerBookingsResult {
    bookings = List.copyOf(bookings);
  }
}
