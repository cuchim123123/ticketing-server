package ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation;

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

public final class ReleaseReservationHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final Clock clock;

  public ReleaseReservationHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ReleaseReservationResult handle(ReleaseReservationCommand command) {
    Objects.requireNonNull(command, "command required");
    if (command.releaseAuthorizationId() == null || command.releaseAuthorizationId().isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.MISSING_RELEASE_PROOF,
          "INV-008: Unpaid release requires durable releaseAuthorizationId proof");
    }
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
                              "Active lease unavailable for release on lane "
                                  + laneKey.fifoGroupId()));
          Optional<MutationBatch> batch =
              laneEngine.executeRelease(
                  laneKey,
                  lease.epoch(),
                  lease.ownerInstanceId(),
                  command.operationId(),
                  command.reservationId(),
                  command.releaseAuthorizationId(),
                  command.stillSellable(),
                  now);
          long seq = 0L;
          if (batch.isPresent()) {
            boolean ack = fifoQueue.sendMutationBatch(batch.get(), clock.instant());
            if (!ack) {
              throw new InventoryDomainException(
                  InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                  "Release batch handoff unacknowledged");
            }
            seq = batch.get().toSeq();
            laneEngine.markDurableAck(laneKey, lease.epoch(), seq);
          }
          return new ReleaseReservationResult(
              command.operationId(), command.reservationId(), "RELEASED", lease.epoch(), seq);
        });
  }
}
