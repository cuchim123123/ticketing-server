package ticketing.inventoryreservation.modules.inventory.presentation.http.getperformanceinventory;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public record GetPerformanceInventoryResponse(
    UUID performanceId,
    int laneCount,
    Map<UUID, CategoryBucketView> categories,
    List<LaneView> lanes) {
  public GetPerformanceInventoryResponse {
    categories = categories == null ? Map.of() : Map.copyOf(categories);
    lanes = lanes == null ? List.of() : List.copyOf(lanes);
  }

  public record CategoryBucketView(
      UUID categoryId,
      int effectiveCapacity,
      int generalAvailable,
      int dedicatedAvailable,
      int held,
      int sold,
      int retired,
      int inTransit,
      boolean conserved) {}

  public record LaneView(
      int laneId, long epoch, long sequence, String state, long journalAppliedSeq) {}
}
