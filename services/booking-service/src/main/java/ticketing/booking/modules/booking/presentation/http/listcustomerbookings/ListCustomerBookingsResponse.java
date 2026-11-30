package ticketing.booking.modules.booking.presentation.http.listcustomerbookings;

import java.util.List;
import ticketing.booking.modules.booking.application.models.BookingSummary;

public record ListCustomerBookingsResponse(List<BookingSummary> bookings) {
  public ListCustomerBookingsResponse {
    bookings = List.copyOf(bookings);
  }
}
