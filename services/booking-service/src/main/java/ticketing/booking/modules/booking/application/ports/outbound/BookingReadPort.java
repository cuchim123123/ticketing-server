package ticketing.booking.modules.booking.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingDetailView;
import ticketing.booking.modules.booking.application.models.BookingSummary;

public interface BookingReadPort {
  Optional<BookingDetailView> findDetailById(UUID bookingId);

  List<BookingSummary> listByCustomer(UUID customerId);
}
