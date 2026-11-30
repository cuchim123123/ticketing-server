package ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

public final class ManageGrantBindingHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final Clock clock;

  public ManageGrantBindingHandler(
      InventoryLaneEnginePort laneEngine, InventoryJournalStorePort journalStore, Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ManageGrantBindingResult handle(ManageGrantBindingCommand command) {
    Objects.requireNonNull(command, "command required");
    LaneKey laneKey = new LaneKey(command.performanceId(), command.laneId());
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
    String outcome =
        laneEngine.executeManageGrantBinding(
            laneKey,
            lease.epoch(),
            lease.ownerInstanceId(),
            command.operationId(),
            command.revoke(),
            command.bindingKey(),
            now);
    return new ManageGrantBindingResult(command.operationId(), command.bindingKey(), outcome);
  }
}
