package ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;

public final class InitializeInventoryHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final String ownerInstanceId;
  private final int leaseSeconds;
  private final Clock clock;

  public InitializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      String ownerInstanceId,
      int leaseSeconds,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.ownerInstanceId = Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    this.leaseSeconds = leaseSeconds;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public InitializeInventoryResult handle(InitializeInventoryCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    int handedOff = 0;
    for (int laneId = 0; laneId < command.laneCount(); laneId++) {
      LaneKey laneKey = new LaneKey(command.performanceId(), laneId);
      LaneLease lease =
          journalStore.acquireOrGetActiveLease(laneKey, ownerInstanceId, now, leaseSeconds);
      Map<UUID, Integer> laneShare = new LinkedHashMap<>();
      for (Map.Entry<UUID, Integer> entry : command.configuredCapacityByCategory().entrySet()) {
        int total = entry.getValue();
        int base = total / command.laneCount();
        int remainder = total % command.laneCount();
        laneShare.put(entry.getKey(), base + (laneId < remainder ? 1 : 0));
      }
      final int currentLaneId = laneId;
      boolean laneHandedOff =
          laneEngine.executeSerialized(
              laneKey,
              () -> {
                Optional<MutationBatch> batch =
                    laneEngine.initializeCapacity(
                        laneKey,
                        lease.epoch(),
                        lease.ownerInstanceId(),
                        command.operationId() + ":lane:" + currentLaneId,
                        laneShare,
                        now);
                if (batch.isPresent()) {
                  boolean ack = fifoQueue.sendMutationBatch(batch.get(), clock.instant());
                  if (!ack) {
                    throw new InventoryDomainException(
                        InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                        "Failed to hand off capacity initialization batch for lane "
                            + laneKey.fifoGroupId());
                  }
                  laneEngine.markDurableAck(laneKey, lease.epoch(), batch.get().toSeq());
                  return true;
                }
                return false;
              });
      if (laneHandedOff) {
        handedOff++;
      }
    }
    return new InitializeInventoryResult(
        command.operationId(), command.performanceId(), command.laneCount(), handedOff);
  }
}
