package ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;

public final class RestoreOrRetireHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final Clock clock;

  public RestoreOrRetireHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public RestoreOrRetireResult handle(RestoreOrRetireCommand command) {
    Objects.requireNonNull(command, "command required");
    LaneKey laneKey = new LaneKey(command.performanceId(), command.laneId());
    return laneEngine.executeSerialized(
        laneKey,
        () -> {
          Instant now = clock.instant();
          LaneLease lease =
              journalStore
                  .findLease(laneKey)
                  .filter(l -> l.isValidAt(now))
                  .orElseThrow(
                      () ->
                          new InventoryDomainException(
                              InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                              "Active lease unavailable on lane " + laneKey.fifoGroupId()));
          Optional<MutationBatch> batch =
              laneEngine.executeRestoreOrRetire(
                  laneKey,
                  lease.epoch(),
                  lease.ownerInstanceId(),
                  command.operationId(),
                  command.reservationId(),
                  command.eligibleForResale(),
                  now);
          long seq = 0L;
          if (batch.isPresent()) {
            boolean ack = fifoQueue.sendMutationBatch(batch.get(), clock.instant());
            if (!ack) {
              throw new InventoryDomainException(
                  InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                  "RestoreOrRetire batch handoff unacknowledged");
            }
            seq = batch.get().toSeq();
            laneEngine.markDurableAck(laneKey, lease.epoch(), seq);
          }
          return new RestoreOrRetireResult(
              command.operationId(),
              command.reservationId(),
              command.eligibleForResale() ? "RESTORED" : "RETIRED",
              seq);
        });
  }
}
