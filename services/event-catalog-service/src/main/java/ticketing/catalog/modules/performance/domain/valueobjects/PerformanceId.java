package ticketing.catalog.modules.performance.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record PerformanceId(UUID value) {
  public PerformanceId {
    Objects.requireNonNull(value, "performanceId must not be null");
  }
}
