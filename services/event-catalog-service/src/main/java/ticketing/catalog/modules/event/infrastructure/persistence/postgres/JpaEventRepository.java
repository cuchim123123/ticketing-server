package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

public class JpaEventRepository implements EventRepository {
  private final SpringDataEventRepository springRepository;

  public JpaEventRepository(SpringDataEventRepository springRepository) {
    this.springRepository = Objects.requireNonNull(springRepository, "springRepository required");
  }

  @Override
  public Optional<Event> findById(EventId id) {
    return springRepository.findById(id.value()).map(EventPersistenceMapper::toDomain);
  }

  @Override
  public boolean existsBySlug(EventSlug slug) {
    return springRepository.existsBySlug(slug.value());
  }

  @Override
  public boolean existsBySlugAndIdNot(EventSlug slug, EventId excludedId) {
    return springRepository.existsBySlugAndIdNot(slug.value(), excludedId.value());
  }

  @Override
  public List<Event> findAll(EventStatus statusFilter) {
    List<EventJpaEntity> rows =
        statusFilter == null
            ? springRepository.findAllByOrderByCreatedAtDesc()
            : springRepository.findByStatusOrderByCreatedAtDesc(statusFilter.name());
    return rows.stream().map(EventPersistenceMapper::toDomain).toList();
  }

  @Override
  public Event save(Event event) {
    EventJpaEntity existing = springRepository.findById(event.id().value()).orElse(null);
    EventJpaEntity saved;
    if (existing == null) {
      saved = springRepository.saveAndFlush(EventPersistenceMapper.toNewEntity(event));
    } else {
      existing.setSlug(event.slug().value());
      existing.setTitle(event.title());
      existing.setDescription(event.description());
      existing.setStatus(event.status().name());
      existing.setUpdatedAt(event.updatedAt());
      saved = springRepository.saveAndFlush(existing);
    }
    return EventPersistenceMapper.toDomain(saved);
  }
}
