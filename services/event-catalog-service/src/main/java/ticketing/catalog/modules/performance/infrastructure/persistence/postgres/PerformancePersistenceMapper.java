package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.entities.TicketCategory;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryCode;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;

final class PerformancePersistenceMapper {
  private PerformancePersistenceMapper() {}

  static Performance toDomain(
      PerformanceJpaEntity entity, List<TicketCategoryJpaEntity> categoryRows) {
    List<TicketCategory> categories =
        categoryRows.stream().map(PerformancePersistenceMapper::toCategoryDomain).toList();
    return Performance.reconstitute(
        new PerformanceId(entity.getId()),
        new CatalogEventId(entity.getEventId()),
        new CatalogVenueId(entity.getVenueId()),
        new PerformanceWindow(entity.getStartsAt(), entity.getEndsAt()),
        new PerformancePolicy(
            entity.getLastSellableAt(),
            entity.getCheckInOpensAt(),
            entity.getCheckInClosesAt(),
            entity.isCancellationEnabled(),
            entity.getCancellationDeadline()),
        PerformanceStatus.valueOf(entity.getStatus()),
        entity.getVersion(),
        entity.getCreatedAt(),
        entity.getUpdatedAt(),
        categories);
  }

  static TicketCategory toCategoryDomain(TicketCategoryJpaEntity row) {
    return TicketCategory.reconstitute(
        new CategoryId(row.getId()),
        CategoryCode.of(row.getCode()),
        row.getName(),
        row.getConfiguredCapacity(),
        CategoryStatus.valueOf(row.getStatus()),
        row.getVersion(),
        row.getCreatedAt(),
        row.getUpdatedAt());
  }

  static PerformanceJpaEntity toNewEntity(Performance p) {
    return new PerformanceJpaEntity(
        p.id().value(),
        p.eventId().value(),
        p.venueId().value(),
        p.window().startsAt(),
        p.window().endsAt(),
        p.policy().lastSellableAt(),
        p.policy().checkInOpensAt(),
        p.policy().checkInClosesAt(),
        p.policy().cancellationEnabled(),
        p.policy().cancellationDeadline(),
        p.status().name(),
        p.version(),
        p.createdAt(),
        p.updatedAt());
  }
}
