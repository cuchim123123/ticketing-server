package ticketing.admission.modules.waitingroom.domain.policies;

import java.time.Duration;
import java.time.Instant;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;

/**
 * ADR-03 Adaptive AIMD Capacity Policy with hysteresis and stale-signal fail-safe. Caps issuance
 * rate AND unused outstanding permits; pauses on temporary zero stock or stale signals.
 */
public final class AdaptiveCapacityPolicy {
  private final int minBatch;
  private final int maxBatch;
  private final int maxOutstandingUnusedGrants;
  private final long maxSignalStalenessSeconds;
  private final long targetRedisP99Ms;
  private final long maxSqsAgeSeconds;
  private int currentBatchSize;

  public AdaptiveCapacityPolicy(
      int initialBatch,
      int minBatch,
      int maxBatch,
      int maxOutstandingUnusedGrants,
      long maxSignalStalenessSeconds,
      long targetRedisP99Ms,
      long maxSqsAgeSeconds) {
    this.currentBatchSize = initialBatch;
    this.minBatch = minBatch;
    this.maxBatch = maxBatch;
    this.maxOutstandingUnusedGrants = maxOutstandingUnusedGrants;
    this.maxSignalStalenessSeconds = maxSignalStalenessSeconds;
    this.targetRedisP99Ms = targetRedisP99Ms;
    this.maxSqsAgeSeconds = maxSqsAgeSeconds;
  }

  public synchronized int computePermittedGrants(CapacitySignals signals, Instant now) {
    if (signals == null) {
      return 0;
    }
    long ageSec = Duration.between(signals.observedAt(), now).getSeconds();
    if (ageSec > maxSignalStalenessSeconds || ageSec < -5) {
      return 0;
    }
    if (signals.recoveryInProgress() || signals.availableStockEstimate() <= 0) {
      return 0;
    }
    int headroom = maxOutstandingUnusedGrants - signals.activeUnusedGrants();
    if (headroom <= 0) {
      return 0;
    }
    boolean congested =
        signals.redisP99LatencyMs() > targetRedisP99Ms
            || signals.sqsOldestAgeSeconds() > maxSqsAgeSeconds;
    if (congested) {
      currentBatchSize = Math.max(minBatch, currentBatchSize / 2);
    } else if (signals.redisP99LatencyMs() < (targetRedisP99Ms * 7L) / 10L
        && signals.sqsOldestAgeSeconds() <= (maxSqsAgeSeconds / 2L)) {
      currentBatchSize = Math.min(maxBatch, currentBatchSize + Math.max(1, minBatch));
    }
    return Math.min(Math.min(currentBatchSize, headroom), signals.availableStockEstimate());
  }

  public synchronized int currentBatchSize() {
    return currentBatchSize;
  }
}
