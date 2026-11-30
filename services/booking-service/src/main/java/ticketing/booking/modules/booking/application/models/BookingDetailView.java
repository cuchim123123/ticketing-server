package ticketing.booking.modules.booking.application.models;

import java.time.Instant;
import java.util.List;

public record BookingDetailView(
    BookingSummary booking,
    String cancellationIntentType,
    Instant cancellationIntentRequestedAt,
    List<BookingTimelineView> timeline) {
  public BookingDetailView {
    timeline = List.copyOf(timeline);
  }
}
