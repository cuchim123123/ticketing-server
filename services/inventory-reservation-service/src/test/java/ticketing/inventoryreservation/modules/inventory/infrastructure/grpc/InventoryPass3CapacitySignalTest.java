package ticketing.inventoryreservation.modules.inventory.infrastructure.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

final class InventoryPass3CapacitySignalTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

  @Test
  void aud20ComputesLiveAvailableStockJournalLagBackpressureAndAllFencedStatus() {
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);

    InventoryLaneEnginePort laneEngine = mock(InventoryLaneEnginePort.class);
    InventoryJournalStorePort journalStore = mock(InventoryJournalStorePort.class);
    when(laneEngine.configuredLaneCount(perfId)).thenReturn(1);
    when(laneEngine.pendingOutboxCount(lane0)).thenReturn(40L);
    when(laneEngine.snapshotLaneCompact(lane0))
        .thenReturn(
            Optional.of(
                new LaneStateSnapshot(
                    lane0,
                    1L,
                    150L,
                    "h150",
                    LaneLifecycleState.ACTIVE,
                    Map.of(catId, new CategoryBucket(catId, 120, 120, Map.of(), 0, 0, 0, 0)),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    NOW)));
    when(journalStore.getOrInitCheckpoint(any(), anyLong(), any()))
        .thenReturn(new JournalCheckpoint(lane0, 1L, 100L, "h", false, null, NOW));

    InventoryCapacitySignalAggregator agg =
        new InventoryCapacitySignalAggregator(laneEngine, journalStore, 25L, FIXED_CLOCK);
    var resp = agg.compute(List.of(perfId.toString()));

    assertEquals(120, resp.getAvailableStockEstimate());
    assertEquals(50L, resp.getMaxJournalLag());
    assertTrue(resp.getBackpressureActive());
    assertFalse(resp.getAllFencedOrCancelled());

    // Cancelled/fenced lane reports zero sellable stock and allFencedOrCancelled=true
    when(laneEngine.snapshotLaneCompact(lane0))
        .thenReturn(
            Optional.of(
                new LaneStateSnapshot(
                    lane0,
                    1L,
                    150L,
                    "h150",
                    LaneLifecycleState.CANCELLED,
                    Map.of(catId, new CategoryBucket(catId, 120, 120, Map.of(), 0, 0, 0, 0)),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    NOW)));
    var cancelledResp = agg.compute(List.of(perfId.toString()));
    assertEquals(0, cancelledResp.getAvailableStockEstimate());
    assertTrue(cancelledResp.getAllFencedOrCancelled());
    assertTrue(cancelledResp.getBackpressureActive());
  }
}
