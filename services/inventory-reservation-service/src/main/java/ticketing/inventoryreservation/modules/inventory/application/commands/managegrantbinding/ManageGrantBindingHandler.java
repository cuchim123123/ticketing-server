package ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

/**
 * Installs or revokes a controlled-admission permit binding through the exact same atomic Lua
 * outbox and ordered durable publisher protocol as every other lane mutation, ensuring sequence
 * continuity and zero journal gaps.
 */
public final class ManageGrantBindingHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final Clock clock;

  public ManageGrantBindingHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ManageGrantBindingResult execute(ManageGrantBindingCommand command) {
    Objects.requireNonNull(command, "command required");
    LaneKey laneKey = new LaneKey(command.performanceId(), command.laneId());
    Instant now = clock.instant();
    LaneLease lease = ownership.requireOwnedActiveLease(laneKey, now);
    publisher.checkBackpressure(laneKey);

    LaneMutationReceipt receipt =
        laneEngine.executeManageGrantBinding(
            laneKey,
            lease.epoch(),
            lease.ownerInstanceId(),
            command.operationId(),
            command.revoke(),
            command.bindingKey(),
            command.customerId(),
            command.campaignId(),
            command.expiresAt(),
            now);
    if (!receipt.alreadyAcked()) {
      DurablePublishOutcome outcome =
          publisher.awaitDurablePrefix(laneKey, lease, receipt.sequence(), clock.instant());
      if (!outcome.acknowledged()) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
            "Grant binding handoff unacknowledged: " + outcome.failureReason());
      }
    }
    return new ManageGrantBindingResult(
        command.operationId(), command.bindingKey(), receipt.outcomeCode());
  }
}
