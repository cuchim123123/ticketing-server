package ticketing.inventoryreservation.modules.inventory.infrastructure.grpc;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.contracts.inventory.v1.GetCapacitySignalResponse;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Computes real-time downstream Inventory capacity signals for Admission AIMD pacing (AUD-20): live
 * available stock across lanes, real durable journal lag ({@code redisSeq - appliedSeq}),
 * backpressure state, and fenced/cancelled status.
 */
final class InventoryCapacitySignalAggregator {
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final long backpressureLagThreshold;
  private final Clock clock;

  InventoryCapacitySignalAggregator(
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      long backpressureLagThreshold,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.backpressureLagThreshold = Math.max(1L, backpressureLagThreshold);
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  GetCapacitySignalResponse compute(List<String> rawPerformanceIds) {
    Instant now = clock.instant();
    int totalAvailable = 0;
    long maxJournalLag = 0L;
    int totalLanes = 0;
    int nonActiveLanes = 0;

    for (String rawId : rawPerformanceIds) {
      if (rawId == null || rawId.isBlank()) {
        continue;
      }
      UUID perfId = UUID.fromString(rawId.trim());
      int laneCount = laneEngine.configuredLaneCount(perfId);
      for (int laneId = 0; laneId < laneCount; laneId++) {
        LaneKey key = new LaneKey(perfId, laneId);
        Optional<LaneStateSnapshot> snapOpt = laneEngine.snapshotLaneCompact(key);
        if (snapOpt.isEmpty()) {
          snapOpt = journalStore.findLatestCertifiedSnapshot(key);
        }
        if (snapOpt.isEmpty()) {
          continue;
        }
        totalLanes++;
        LaneStateSnapshot snap = snapOpt.get();
        if (snap.state() != LaneLifecycleState.ACTIVE) {
          nonActiveLanes++;
          continue;
        }
        for (CategoryBucket bucket : snap.categoryBuckets().values()) {
          totalAvailable += Math.max(0, bucket.generalAvailable());
          for (Integer dedicated : bucket.dedicatedAvailableByOffer().values()) {
            totalAvailable += Math.max(0, dedicated == null ? 0 : dedicated);
          }
        }
        JournalCheckpoint cp = journalStore.getOrInitCheckpoint(key, snap.epoch(), now);
        long lag = Math.max(0L, snap.sequence() - cp.lastAppliedSeq());
        long pendingOutbox = Math.max(0L, laneEngine.pendingOutboxCount(key));
        maxJournalLag = Math.max(maxJournalLag, Math.max(lag, pendingOutbox));
      }
    }

    boolean allFenced = totalLanes > 0 && nonActiveLanes == totalLanes;
    boolean backpressure = allFenced || maxJournalLag >= backpressureLagThreshold;
    long estimatedP95Ms = backpressure ? 500L : Math.min(250L, 15L + maxJournalLag);

    return GetCapacitySignalResponse.newBuilder()
        .setAvailableStockEstimate(allFenced ? 0 : totalAvailable)
        .setMaxJournalLag(maxJournalLag)
        .setBackpressureActive(backpressure)
        .setP95ReserveLatencyMs(estimatedP95Ms)
        .setMeasuredAtEpochMs(now.toEpochMilli())
        .setAllFencedOrCancelled(allFenced)
        .build();
  }
}
