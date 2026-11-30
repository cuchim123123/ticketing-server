package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;

public final class PerformanceUuidGenerator implements PerformanceIdGenerator {
  @Override
  public PerformanceId nextPerformanceId() {
    return new PerformanceId(UUID.randomUUID());
  }

  @Override
  public CategoryId nextCategoryId() {
    return new CategoryId(UUID.randomUUID());
  }

  @Override
  public UUID nextMessageId() {
    return UUID.randomUUID();
  }
}
