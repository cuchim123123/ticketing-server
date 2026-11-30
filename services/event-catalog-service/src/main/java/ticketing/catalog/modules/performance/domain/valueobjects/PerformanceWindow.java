package ticketing.catalog.modules.performance.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;

public record PerformanceWindow(Instant startsAt, Instant endsAt) {
  public PerformanceWindow {
    if (startsAt == null || endsAt == null) {
      throw new PerformanceDomainException("Performance start and end timestamps are required");
    }
    if (!startsAt.isBefore(endsAt)) {
      throw new PerformanceDomainException("Performance startsAt must be strictly before endsAt");
    }
  }

  public boolean overlaps(PerformanceWindow other) {
    Objects.requireNonNull(other, "other window must not be null");
    return startsAt.isBefore(other.endsAt) && other.startsAt.isBefore(endsAt);
  }
}
