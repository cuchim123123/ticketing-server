package ticketing.catalog.modules.venue.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.springframework.transaction.annotation.Transactional;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueRepository;
import ticketing.catalog.modules.venue.domain.aggregates.Venue;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueId;

public class JpaVenueRepository implements VenueRepository {
  private final SpringDataVenueRepository repo;
  private final VenuePersistenceMapper mapper;

  public JpaVenueRepository(SpringDataVenueRepository repo, VenuePersistenceMapper mapper) {
    this.repo = Objects.requireNonNull(repo, "repo must not be null");
    this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<Venue> findById(VenueId id) {
    return repo.findById(id.value()).map(mapper::toDomain);
  }

  @Override
  @Transactional(readOnly = true)
  public List<Venue> findAll() {
    return repo.findAll().stream().map(mapper::toDomain).toList();
  }

  @Override
  @Transactional
  public Venue save(Venue venue) {
    Optional<VenueJpaEntity> existing = repo.findById(venue.id().value());
    VenueJpaEntity row;
    if (existing.isPresent()) {
      row = existing.get();
      row.setName(venue.name());
      row.setAddress(venue.address());
      row.setTimezone(venue.timezone().value());
      row.setStatus(venue.status().name());
      row.setUpdatedAt(venue.updatedAt());
    } else {
      row = mapper.toNewEntity(venue);
    }
    return mapper.toDomain(repo.saveAndFlush(row));
  }
}
