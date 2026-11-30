package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public record PerformanceInventoryView(
    UUID performanceId,
    int laneCount,
    Map<UUID, CategoryAggregateView> categories,
    List<LaneSummaryView> lanes) {
  public PerformanceInventoryView {
    categories = categories == null ? Map.of() : Map.copyOf(categories);
    lanes = lanes == null ? List.of() : List.copyOf(lanes);
  }

  public record CategoryAggregateView(
      UUID categoryId,
      int effectiveCapacity,
      int generalAvailable,
      int dedicatedAvailable,
      int held,
      int sold,
      int retired,
      int inTransit,
      boolean conserved) {}

  public record LaneSummaryView(
      int laneId, long epoch, long sequence, String state, long journalAppliedSeq) {}
}
