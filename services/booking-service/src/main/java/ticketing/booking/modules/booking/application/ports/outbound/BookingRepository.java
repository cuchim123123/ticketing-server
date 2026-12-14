package ticketing.booking.modules.booking.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;

public interface BookingRepository {
  Optional<Booking> findById(UUID bookingId);

  Optional<Booking> findByIdForUpdate(UUID bookingId);

  Optional<Booking> findByReservationId(UUID reservationId);

  List<Booking> findByPerformanceId(UUID performanceId);

  List<Booking> findByPerformanceIdPage(UUID performanceId, UUID afterBookingId, int pageSize);

  List<Booking> findExpiredUnpaidBookings(Instant now, int limit);

  List<Booking> findUnavailableAtCheckInCloseBookings(Instant now, int limit);

  Booking save(Booking booking);

  Optional<CancellationIntent> findCancellationIntent(UUID bookingId);

  CancellationIntent saveCancellationIntent(CancellationIntent intent);

  default void deleteCancellationIntent(UUID bookingId) {}

  default int updateActivePerformanceDeadlines(
      UUID performanceId,
      Instant lastSellableAt,
      Instant checkInClosesAt,
      Boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant now) {
    return 0;
  }
}
