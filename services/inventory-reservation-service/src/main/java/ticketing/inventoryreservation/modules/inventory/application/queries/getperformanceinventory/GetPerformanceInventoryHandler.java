package ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory;

import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceInventoryView;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

public final class GetPerformanceInventoryHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final Clock clock;

  public GetPerformanceInventoryHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public GetPerformanceInventoryResult execute(GetPerformanceInventoryQuery query) {
    Objects.requireNonNull(query, "query required");
    int laneCount = laneEngine.configuredLaneCount(query.performanceId());
    Map<UUID, CategorySum> sums = new LinkedHashMap<>();
    List<PerformanceInventoryView.LaneSummaryView> laneViews = new ArrayList<>();

    for (int laneId = 0; laneId < laneCount; laneId++) {
      LaneKey key = new LaneKey(query.performanceId(), laneId);
      // Use compact snapshot (skips loading/deserializing full reservations map!)
      LaneStateSnapshot snap = laneEngine.snapshotLaneCompact(key).orElse(null);
      if (snap == null) {
        continue;
      }
      JournalCheckpoint cp = journalStore.getOrInitCheckpoint(key, snap.epoch(), clock.instant());
      laneViews.add(
          new PerformanceInventoryView.LaneSummaryView(
              laneId, snap.epoch(), snap.sequence(), snap.state().name(), cp.lastAppliedSeq()));
      for (CategoryBucket b : snap.categoryBuckets().values()) {
        CategorySum acc = sums.computeIfAbsent(b.categoryId(), k -> new CategorySum());
        acc.add(b);
      }
    }
    Map<UUID, PerformanceInventoryView.CategoryAggregateView> categories = new LinkedHashMap<>();
    for (Map.Entry<UUID, CategorySum> e : sums.entrySet()) {
      categories.put(e.getKey(), e.getValue().toView(e.getKey()));
    }
    return new GetPerformanceInventoryResult(
        new PerformanceInventoryView(query.performanceId(), laneCount, categories, laneViews));
  }

  private static final class CategorySum {
    private int effectiveCapacity;
    private int generalAvailable;
    private int dedicatedAvailable;
    private int held;
    private int sold;
    private int retired;
    private int inTransit;

    private void add(CategoryBucket b) {
      effectiveCapacity += b.effectiveCapacity();
      generalAvailable += b.generalAvailable();
      dedicatedAvailable += b.totalDedicatedAvailable();
      held += b.held();
      sold += b.sold();
      retired += b.retired();
      inTransit += b.inTransit();
    }

    private PerformanceInventoryView.CategoryAggregateView toView(UUID categoryId) {
      long total = (long) generalAvailable + dedicatedAvailable + held + sold + retired + inTransit;
      return new PerformanceInventoryView.CategoryAggregateView(
          categoryId,
          effectiveCapacity,
          generalAvailable,
          dedicatedAvailable,
          held,
          sold,
          retired,
          inTransit,
          total == effectiveCapacity);
    }
  }
}
