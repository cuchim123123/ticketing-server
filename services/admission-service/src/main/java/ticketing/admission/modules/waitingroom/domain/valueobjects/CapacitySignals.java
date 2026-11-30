package ticketing.admission.modules.waitingroom.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;

public record CapacitySignals(
    Instant observedAt,
    long redisP99LatencyMs,
    long sqsOldestAgeSeconds,
    int availableStockEstimate,
    int activeUnusedGrants,
    boolean recoveryInProgress) {
  public CapacitySignals {
    Objects.requireNonNull(observedAt, "observedAt required");
  }
}
