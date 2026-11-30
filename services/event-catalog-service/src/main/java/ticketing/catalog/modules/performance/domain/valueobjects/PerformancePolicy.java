package ticketing.catalog.modules.performance.domain.valueobjects;

import java.time.Instant;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;

public record PerformancePolicy(
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    boolean cancellationEnabled,
    Instant cancellationDeadline) {

  public PerformancePolicy {
    if (lastSellableAt == null) {
      throw new PerformanceDomainException("lastSellableAt is required");
    }
    if (checkInOpensAt == null || checkInClosesAt == null) {
      throw new PerformanceDomainException("Check-in open and close timestamps are required");
    }
    if (!checkInOpensAt.isBefore(checkInClosesAt)) {
      throw new PerformanceDomainException(
          "checkInOpensAt must be strictly before checkInClosesAt");
    }
    if (!cancellationEnabled && cancellationDeadline != null) {
      throw new PerformanceDomainException(
          "cancellationDeadline must be null when cancellation is disabled");
    }
    if (cancellationEnabled) {
      if (cancellationDeadline == null) {
        throw new PerformanceDomainException(
            "cancellationDeadline is required when cancellation is enabled");
      }
      if (!cancellationDeadline.isBefore(checkInOpensAt)) {
        throw new PerformanceDomainException(
            "cancellationDeadline must be strictly before checkInOpensAt");
      }
    }
  }

  public static PerformancePolicy create(
      Instant startsAt,
      Instant lastSellableAt,
      Instant checkInOpensAt,
      Instant checkInClosesAt,
      boolean cancellationEnabled,
      Instant cancellationDeadline) {
    Instant resolvedLastSellable = lastSellableAt != null ? lastSellableAt : startsAt;
    return new PerformancePolicy(
        resolvedLastSellable,
        checkInOpensAt,
        checkInClosesAt,
        cancellationEnabled,
        cancellationDeadline);
  }
}
