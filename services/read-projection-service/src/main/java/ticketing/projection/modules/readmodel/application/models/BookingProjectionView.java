package ticketing.projection.modules.readmodel.application.models;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record BookingProjectionView(
    UUID bookingId,
    UUID customerId,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    long latestSequence,
    long sourceVersion,
    Instant updatedAt,
    List<BookingStreamEvent> recentEvents) {
  public BookingProjectionView {
    recentEvents = List.copyOf(recentEvents);
  }
}
