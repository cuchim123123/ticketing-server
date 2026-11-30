package ticketing.catalog.modules.performance.application.ports.outbound;

import java.util.UUID;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;

public interface PerformanceIdGenerator {
  PerformanceId nextPerformanceId();

  CategoryId nextCategoryId();

  UUID nextMessageId();
}
