package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.catalog.modules.event.application.ports.outbound.EventOutboxPort;
import ticketing.catalog.modules.event.domain.aggregates.Event;

public final class JpaEventOutboxAdapter implements EventOutboxPort {
  private final SpringDataEventRepository eventRepository;

  public JpaEventOutboxAdapter(SpringDataEventRepository eventRepository) {
    this.eventRepository = Objects.requireNonNull(eventRepository, "eventRepository required");
  }

  @Override
  public void recordEventLifecycle(Event event, String eventType, Instant occurredAt) {
    String payload =
        "{\"eventId\":\""
            + event.id().value()
            + "\",\"slug\":\""
            + escapeJson(event.slug().value())
            + "\",\"title\":\""
            + escapeJson(event.title())
            + "\",\"status\":\""
            + event.status().name()
            + "\",\"version\":"
            + event.version()
            + "}";
    eventRepository.insertEventOutbox(
        UUID.randomUUID(),
        event.id().value(),
        event.version(),
        eventType,
        event.id().value().toString(),
        payload,
        occurredAt);
  }

  private static String escapeJson(String raw) {
    if (raw == null) {
      return "";
    }
    return raw.replace("\\", "\\\\").replace("\"", "\\\"");
  }
}
