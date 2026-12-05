package ticketing.booking.modules.booking.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingDetailView;
import ticketing.booking.modules.booking.application.models.BookingSummary;

public interface BookingReadPort {
  Optional<BookingDetailView> findDetailById(UUID bookingId);

  List<BookingSummary> listByCustomer(UUID customerId);

  default Optional<BookingCommercialSummaryView> findCommercialSummaryById(UUID bookingId) {
    return Optional.empty();
  }

  default List<BookingCommercialSummaryView> listAllCommercialSummaries() {
    return List.of();
  }

  record BookingCommercialSummaryView(
      UUID bookingId,
      UUID reservationId,
      UUID customerId,
      UUID campaignId,
      UUID performanceId,
      String status,
      String fulfillmentStatus,
      long totalAmount,
      String currency,
      Instant checkoutDeadline,
      long version) {}
}
