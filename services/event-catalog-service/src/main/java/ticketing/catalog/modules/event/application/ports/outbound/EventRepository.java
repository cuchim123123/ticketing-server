package ticketing.catalog.modules.event.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

public interface EventRepository {
  Optional<Event> findById(EventId id);

  boolean existsBySlug(EventSlug slug);

  boolean existsBySlugAndIdNot(EventSlug slug, EventId excludedId);

  List<Event> findAll(EventStatus statusFilter);

  Event save(Event event);
}
