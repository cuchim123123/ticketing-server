package ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot;

import java.util.List;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;

public record GetBookingStreamSnapshotResult(
    BookingProjectionView snapshot, List<BookingStreamEvent> missedEvents) {
  public GetBookingStreamSnapshotResult {
    missedEvents = List.copyOf(missedEvents);
  }
}
