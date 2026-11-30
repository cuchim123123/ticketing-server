package ticketing.booking.modules.booking.application.queries.getbookingdetail;

import java.util.Objects;
import ticketing.booking.modules.booking.application.exceptions.BookingAccessDeniedException;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.models.BookingDetailView;
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;

public final class GetBookingDetailHandler {
  private final BookingReadPort readPort;

  public GetBookingDetailHandler(BookingReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public GetBookingDetailResult handle(GetBookingDetailQuery query) {
    Objects.requireNonNull(query, "query required");
    BookingDetailView detail =
        readPort
            .findDetailById(query.bookingId())
            .orElseThrow(
                () -> new BookingNotFoundException("Booking not found: " + query.bookingId()));
    if (!query.admin() && !detail.booking().customerId().equals(query.requesterId())) {
      throw new BookingAccessDeniedException("Booking belongs to another customer");
    }
    return new GetBookingDetailResult(detail);
  }
}
