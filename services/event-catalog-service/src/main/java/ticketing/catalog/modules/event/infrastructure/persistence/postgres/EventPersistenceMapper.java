package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

final class EventPersistenceMapper {
  private EventPersistenceMapper() {}

  static Event toDomain(EventJpaEntity entity) {
    return Event.reconstitute(
        new EventId(entity.getId()),
        EventSlug.of(entity.getSlug()),
        entity.getTitle(),
        entity.getDescription(),
        EventStatus.valueOf(entity.getStatus()),
        entity.getVersion(),
        entity.getCreatedAt(),
        entity.getUpdatedAt());
  }

  static EventJpaEntity toNewEntity(Event event) {
    return new EventJpaEntity(
        event.id().value(),
        event.slug().value(),
        event.title(),
        event.description(),
        event.status().name(),
        event.version(),
        event.createdAt(),
        event.updatedAt());
  }
}
