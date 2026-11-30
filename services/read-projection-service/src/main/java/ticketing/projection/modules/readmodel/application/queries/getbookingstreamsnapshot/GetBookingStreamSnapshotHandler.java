package ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot;

import java.util.List;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionAccessDeniedException;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionNotFoundException;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

public final class GetBookingStreamSnapshotHandler {
  private final ProjectionStorePort store;

  public GetBookingStreamSnapshotHandler(ProjectionStorePort store) {
    this.store = Objects.requireNonNull(store, "store required");
  }

  public GetBookingStreamSnapshotResult handle(GetBookingStreamSnapshotQuery query) {
    Objects.requireNonNull(query, "query required");
    long gen = store.activeGeneration();
    BookingProjectionView view =
        store
            .findBookingProjection(gen, query.bookingId())
            .orElseThrow(
                () ->
                    new ProjectionNotFoundException(
                        "Booking projection not found: " + query.bookingId()));
    if (!query.admin() && !view.customerId().equals(query.requesterId())) {
      throw new ProjectionAccessDeniedException("Booking stream belongs to another customer");
    }
    List<BookingStreamEvent> missed =
        store.listBookingEventsAfter(query.bookingId(), query.afterSequence());
    return new GetBookingStreamSnapshotResult(view, missed);
  }
}
