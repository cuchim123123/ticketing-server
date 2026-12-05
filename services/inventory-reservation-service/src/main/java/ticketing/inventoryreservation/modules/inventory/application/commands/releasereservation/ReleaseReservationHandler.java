package ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation;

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

public final class ReleaseReservationHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final Clock clock;

  public ReleaseReservationHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ReleaseReservationResult execute(ReleaseReservationCommand command) {
    Objects.requireNonNull(command, "command required");
    if (command.releaseAuthorizationId() == null || command.releaseAuthorizationId().isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.MISSING_RELEASE_PROOF,
          "INV-008: Unpaid release requires durable releaseAuthorizationId proof");
    }
    LaneKey laneKey = new LaneKey(command.performanceId(), command.laneId());
    Instant now = clock.instant();
    LaneLease lease = ownership.requireOwnedActiveLease(laneKey, now);
    publisher.checkBackpressure(laneKey);

    LaneMutationReceipt receipt =
        laneEngine.executeRelease(
            laneKey,
            lease.epoch(),
            lease.ownerInstanceId(),
            command.operationId(),
            command.reservationId(),
            command.releaseAuthorizationId(),
            command.stillSellable(),
            now);
    if (!receipt.alreadyAcked()) {
      DurablePublishOutcome outcome =
          publisher.awaitDurablePrefix(laneKey, lease, receipt.sequence(), clock.instant());
      if (!outcome.acknowledged()) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
            "Release batch handoff unacknowledged: " + outcome.failureReason());
      }
    }
    return new ReleaseReservationResult(
        command.operationId(),
        command.reservationId(),
        "RELEASED",
        receipt.epoch(),
        receipt.sequence());
  }
}
