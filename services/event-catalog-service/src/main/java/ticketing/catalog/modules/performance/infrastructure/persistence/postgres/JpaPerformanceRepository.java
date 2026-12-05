package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.entities.TicketCategory;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;

public class JpaPerformanceRepository implements PerformanceRepository, CatalogReferenceReader {
  private static final Set<String> SCHEDULED_STATUSES = Set.of("DRAFT", "PUBLISHING", "PUBLISHED");

  private final SpringDataPerformanceRepository performanceRepository;
  private final SpringDataTicketCategoryRepository categoryRepository;

  public JpaPerformanceRepository(
      SpringDataPerformanceRepository performanceRepository,
      SpringDataTicketCategoryRepository categoryRepository) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
    this.categoryRepository =
        Objects.requireNonNull(categoryRepository, "categoryRepository required");
  }

  @Override
  public boolean eventExists(CatalogEventId eventId) {
    return performanceRepository.countEventById(eventId.value()) > 0;
  }

  @Override
  public boolean venueExists(CatalogVenueId venueId) {
    return performanceRepository.countVenueById(venueId.value()) > 0;
  }

  @Override
  public Optional<Performance> findById(PerformanceId id) {
    return performanceRepository
        .findById(id.value())
        .map(
            entity ->
                PerformancePersistenceMapper.toDomain(
                    entity, categoryRepository.findByPerformanceIdOrderByCreatedAtAsc(id.value())));
  }

  @Override
  public Optional<Performance> findByIdForUpdate(PerformanceId id) {
    return performanceRepository
        .findByIdForUpdate(id.value())
        .map(
            entity ->
                PerformancePersistenceMapper.toDomain(
                    entity, categoryRepository.findByPerformanceIdOrderByCreatedAtAsc(id.value())));
  }

  @Override
  public Optional<Performance> findByCategoryId(CategoryId categoryId) {
    return categoryRepository
        .findById(categoryId.value())
        .flatMap(row -> findById(new PerformanceId(row.getPerformanceId())));
  }

  @Override
  public List<Performance> findByEventId(CatalogEventId eventId) {
    return performanceRepository.findByEventIdOrderByStartsAtAsc(eventId.value()).stream()
        .map(
            entity ->
                PerformancePersistenceMapper.toDomain(
                    entity,
                    categoryRepository.findByPerformanceIdOrderByCreatedAtAsc(entity.getId())))
        .toList();
  }

  @Override
  public List<Performance> findScheduledAtVenue(CatalogVenueId venueId) {
    return performanceRepository
        .findByVenueIdAndStatusIn(venueId.value(), SCHEDULED_STATUSES)
        .stream()
        .map(entity -> PerformancePersistenceMapper.toDomain(entity, List.of()))
        .toList();
  }

  @Override
  public Performance save(Performance performance) {
    PerformanceJpaEntity existing =
        performanceRepository.findById(performance.id().value()).orElse(null);
    PerformanceJpaEntity savedPerformance;
    if (existing == null) {
      savedPerformance =
          performanceRepository.saveAndFlush(PerformancePersistenceMapper.toNewEntity(performance));
    } else {
      existing.setVenueId(performance.venueId().value());
      existing.setStartsAt(performance.window().startsAt());
      existing.setEndsAt(performance.window().endsAt());
      existing.setLastSellableAt(performance.policy().lastSellableAt());
      existing.setCheckInOpensAt(performance.policy().checkInOpensAt());
      existing.setCheckInClosesAt(performance.policy().checkInClosesAt());
      existing.setCancellationEnabled(performance.policy().cancellationEnabled());
      existing.setCancellationDeadline(performance.policy().cancellationDeadline());
      existing.setStatus(performance.status().name());
      existing.setUpdatedAt(performance.updatedAt());
      savedPerformance = performanceRepository.saveAndFlush(existing);
    }

    for (TicketCategory category : performance.categories()) {
      TicketCategoryJpaEntity existingCategory =
          categoryRepository.findById(category.id().value()).orElse(null);
      if (existingCategory == null) {
        categoryRepository.saveAndFlush(
            new TicketCategoryJpaEntity(
                category.id().value(),
                performance.id().value(),
                category.code().value(),
                category.name(),
                category.configuredCapacity(),
                category.status().name(),
                category.version(),
                category.createdAt(),
                category.updatedAt()));
      } else {
        existingCategory.setName(category.name());
        existingCategory.setConfiguredCapacity(category.configuredCapacity());
        existingCategory.setStatus(category.status().name());
        existingCategory.setUpdatedAt(category.updatedAt());
        categoryRepository.saveAndFlush(existingCategory);
      }
    }

    List<TicketCategoryJpaEntity> savedCategories =
        categoryRepository.findByPerformanceIdOrderByCreatedAtAsc(savedPerformance.getId());
    return PerformancePersistenceMapper.toDomain(savedPerformance, savedCategories);
  }
}
