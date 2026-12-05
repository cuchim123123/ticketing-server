package ticketing.catalog.modules.performance.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;

public interface PerformanceRepository {
  Optional<Performance> findById(PerformanceId id);

  default Optional<Performance> findByIdForUpdate(PerformanceId id) {
    return findById(id);
  }

  Optional<Performance> findByCategoryId(CategoryId categoryId);

  List<Performance> findByEventId(CatalogEventId eventId);

  List<Performance> findScheduledAtVenue(CatalogVenueId venueId);

  Performance save(Performance performance);
}
