package ticketing.inventoryreservation.modules.inventory.presentation.http.getperformanceinventory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryQuery;

@RestController
public final class GetPerformanceInventoryController {
  private final GetPerformanceInventoryHandler handler;

  public GetPerformanceInventoryController(GetPerformanceInventoryHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/admin/inventory/performances/{performanceId}")
  public ResponseEntity<GetPerformanceInventoryResponse> getInventory(
      @PathVariable("performanceId") UUID performanceId) {
    var inv = handler.execute(new GetPerformanceInventoryQuery(performanceId)).inventory();
    Map<UUID, GetPerformanceInventoryResponse.CategoryBucketView> cats = new LinkedHashMap<>();
    inv.categories()
        .forEach(
            (id, c) ->
                cats.put(
                    id,
                    new GetPerformanceInventoryResponse.CategoryBucketView(
                        c.categoryId(),
                        c.effectiveCapacity(),
                        c.generalAvailable(),
                        c.dedicatedAvailable(),
                        c.held(),
                        c.sold(),
                        c.retired(),
                        c.inTransit(),
                        c.conserved())));
    var lanes =
        inv.lanes().stream()
            .map(
                l ->
                    new GetPerformanceInventoryResponse.LaneView(
                        l.laneId(), l.epoch(), l.sequence(), l.state(), l.journalAppliedSeq()))
            .toList();
    return ResponseEntity.ok(
        new GetPerformanceInventoryResponse(inv.performanceId(), inv.laneCount(), cats, lanes));
  }
}
