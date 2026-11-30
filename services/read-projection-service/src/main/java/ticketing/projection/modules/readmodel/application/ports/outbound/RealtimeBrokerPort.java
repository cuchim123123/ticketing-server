package ticketing.projection.modules.readmodel.application.ports.outbound;

import java.util.UUID;
import java.util.function.Consumer;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;

/**
 * Subscribe-before-snapshot realtime broker (isolated Projection Redis Pub/Sub production target).
 */
public interface RealtimeBrokerPort {
  AutoCloseable subscribe(UUID bookingId, Consumer<BookingStreamEvent> listener);

  void publish(BookingStreamEvent event);
}
