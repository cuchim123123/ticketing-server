package ticketing.projection.modules.readmodel.infrastructure.realtime;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;

public final class InProcessRealtimeBroker implements RealtimeBrokerPort {
  private final Map<UUID, List<Consumer<BookingStreamEvent>>> subscribers =
      new ConcurrentHashMap<>();

  @Override
  public AutoCloseable subscribe(UUID bookingId, Consumer<BookingStreamEvent> listener) {
    List<Consumer<BookingStreamEvent>> list =
        subscribers.computeIfAbsent(bookingId, k -> new CopyOnWriteArrayList<>());
    list.add(listener);
    return () -> list.remove(listener);
  }

  @Override
  public void publish(BookingStreamEvent event) {
    List<Consumer<BookingStreamEvent>> list = subscribers.get(event.bookingId());
    if (list == null) {
      return;
    }
    for (Consumer<BookingStreamEvent> listener : list) {
      listener.accept(event);
    }
  }
}
