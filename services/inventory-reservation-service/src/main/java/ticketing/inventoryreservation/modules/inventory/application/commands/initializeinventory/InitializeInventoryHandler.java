package ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

public final class InitializeInventoryHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final Optional<InventoryJournalStorePort> journalStore;
  private final int leaseSeconds;
  private final Clock clock;

  public InitializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      int leaseSeconds,
      Clock clock) {
    this(laneEngine, publisher, ownership, null, leaseSeconds, clock);
  }

  public InitializeInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      int leaseSeconds,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.journalStore = Optional.ofNullable(journalStore);
    this.leaseSeconds = leaseSeconds;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public InitializeInventoryResult execute(InitializeInventoryCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    int handedOff = 0;
    for (int laneId = 0; laneId < command.laneCount(); laneId++) {
      LaneKey laneKey = new LaneKey(command.performanceId(), laneId);
      if (isAlreadyInitializedByPeer(laneKey, now)) {
        continue;
      }
      LaneLease lease = ownership.acquireInitialLease(laneKey, now, leaseSeconds);
      Map<UUID, Integer> laneShare = new LinkedHashMap<>();
      for (Map.Entry<UUID, Integer> entry : command.configuredCapacityByCategory().entrySet()) {
        int total = entry.getValue();
        int base = total / command.laneCount();
        int remainder = total % command.laneCount();
        laneShare.put(entry.getKey(), base + (laneId < remainder ? 1 : 0));
      }
      LaneMutationReceipt receipt =
          laneEngine.initializeCapacity(
              laneKey,
              lease.epoch(),
              lease.ownerInstanceId(),
              command.operationId() + ":lane:" + laneId,
              laneShare,
              now);
      if (!receipt.alreadyAcked()) {
        DurablePublishOutcome outcome =
            publisher.awaitDurablePrefix(laneKey, lease, receipt.sequence(), clock.instant());
        if (!outcome.acknowledged()) {
          throw new InventoryDomainException(
              InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
              "Failed to hand off capacity initialization batch for lane "
                  + laneKey.fifoGroupId()
                  + ": "
                  + outcome.failureReason());
        }
        handedOff++;
      }
    }
    return new InitializeInventoryResult(
        command.operationId(), command.performanceId(), command.laneCount(), handedOff);
  }

  private boolean isAlreadyInitializedByPeer(LaneKey laneKey, Instant now) {
    if (journalStore.isEmpty()) {
      return false;
    }
    Optional<LaneLease> existing = journalStore.get().findLeaseFresh(laneKey);
    if (existing.isEmpty()) {
      return false;
    }
    LaneLease cur = existing.get();
    return cur.isValidAt(now)
        && !ownership.ownerInstanceId().equals(cur.ownerInstanceId())
        && laneEngine
            .snapshotLaneCompact(laneKey)
            .map(s -> !s.categoryBuckets().isEmpty())
            .orElse(false);
  }
}
