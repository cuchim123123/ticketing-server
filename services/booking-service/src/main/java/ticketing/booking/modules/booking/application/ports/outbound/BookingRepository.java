package ticketing.booking.modules.booking.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;

public interface BookingRepository {
  Optional<Booking> findById(UUID bookingId);

  Optional<Booking> findByReservationId(UUID reservationId);

  List<Booking> findByPerformanceId(UUID performanceId);

  Booking save(Booking booking);

  Optional<CancellationIntent> findCancellationIntent(UUID bookingId);

  CancellationIntent saveCancellationIntent(CancellationIntent intent);
}
