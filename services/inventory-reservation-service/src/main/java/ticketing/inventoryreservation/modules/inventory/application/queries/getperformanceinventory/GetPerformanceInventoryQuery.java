package ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory;

import java.util.Objects;
import java.util.UUID;

public record GetPerformanceInventoryQuery(UUID performanceId) {
  public GetPerformanceInventoryQuery {
    Objects.requireNonNull(performanceId, "performanceId required");
  }
}
