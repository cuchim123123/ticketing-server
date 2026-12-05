package ticketing.admission.modules.waitingroom.domain.policies;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;

/**
 * ADR-03 Adaptive AIMD Capacity Policy with per-campaign state, hysteresis, and stale-signal
 * fail-safe. Caps issuance rate AND unused outstanding permits; pauses on temporary zero stock or
 * stale signals.
 */
public final class AdaptiveCapacityPolicy {
  private static final UUID DEFAULT_CAMPAIGN = new UUID(0L, 0L);

  private final int initialBatch;
  private final int minBatch;
  private final int maxBatch;
  private final int maxOutstandingUnusedGrants;
  private final long maxSignalStalenessSeconds;
  private final long targetRedisP99Ms;
  private final long maxSqsAgeSeconds;
  private final Map<UUID, Integer> batchSizesByCampaign =
      Collections.synchronizedMap(new HashMap<>());

  public AdaptiveCapacityPolicy(
      int initialBatch,
      int minBatch,
      int maxBatch,
      int maxOutstandingUnusedGrants,
      long maxSignalStalenessSeconds,
      long targetRedisP99Ms,
      long maxSqsAgeSeconds) {
    this.initialBatch = initialBatch;
    this.minBatch = minBatch;
    this.maxBatch = maxBatch;
    this.maxOutstandingUnusedGrants = maxOutstandingUnusedGrants;
    this.maxSignalStalenessSeconds = maxSignalStalenessSeconds;
    this.targetRedisP99Ms = targetRedisP99Ms;
    this.maxSqsAgeSeconds = maxSqsAgeSeconds;
    this.batchSizesByCampaign.put(DEFAULT_CAMPAIGN, initialBatch);
  }

  public int computePermittedGrants(CapacitySignals signals, Instant now) {
    return computePermittedGrants(DEFAULT_CAMPAIGN, signals, now);
  }

  public int computePermittedGrants(UUID campaignId, CapacitySignals signals, Instant now) {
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
    UUID key = campaignId == null ? DEFAULT_CAMPAIGN : campaignId;
    boolean congested =
        signals.redisP99LatencyMs() > targetRedisP99Ms
            || signals.sqsOldestAgeSeconds() > maxSqsAgeSeconds;
    boolean healthy =
        !congested
            && signals.redisP99LatencyMs() < (targetRedisP99Ms * 7L) / 10L
            && signals.sqsOldestAgeSeconds() <= (maxSqsAgeSeconds / 2L);
    int updatedBatch =
        batchSizesByCampaign.compute(
            key,
            (ignored, prev) -> {
              int current = prev == null ? initialBatch : prev;
              if (congested) {
                return Math.max(minBatch, current / 2);
              }
              if (healthy) {
                return Math.min(maxBatch, current + Math.max(1, minBatch));
              }
              return current;
            });
    return Math.min(Math.min(updatedBatch, headroom), signals.availableStockEstimate());
  }

  public int currentBatchSize() {
    return currentBatchSize(DEFAULT_CAMPAIGN);
  }

  public int currentBatchSize(UUID campaignId) {
    return batchSizesByCampaign.getOrDefault(
        campaignId == null ? DEFAULT_CAMPAIGN : campaignId, initialBatch);
  }
}
