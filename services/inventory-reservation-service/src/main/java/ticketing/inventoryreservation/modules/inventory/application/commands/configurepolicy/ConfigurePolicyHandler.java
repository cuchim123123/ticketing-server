package ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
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
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

public final class ConfigurePolicyHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final Clock clock;

  public ConfigurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ConfigurePolicyResult handle(ConfigurePolicyCommand command) {
    Objects.requireNonNull(command, "command required");
    String action = command.action().trim().toUpperCase(Locale.ROOT);
    int laneCount = laneEngine.configuredLaneCount(command.performanceId());
    if (laneCount <= 0) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Performance inventory is not initialized: " + command.performanceId());
    }
    Instant now = clock.instant();
    int updated = 0;
    for (int laneId = 0; laneId < laneCount; laneId++) {
      LaneKey laneKey = new LaneKey(command.performanceId(), laneId);
      final int currentLaneId = laneId;
      boolean laneUpdated =
          laneEngine.executeSerialized(
              laneKey,
              () -> {
                LaneLease lease =
                    journalStore
                        .findLease(laneKey)
                        .filter(l -> l.isValidAt(now))
                        .orElseThrow(
                            () ->
                                new InventoryDomainException(
                                    InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                                    "Active lease unavailable for lane " + laneKey.fifoGroupId()));
                String laneOpId = command.operationId() + ":lane:" + currentLaneId;
                Optional<MutationBatch> batch =
                    switch (action) {
                      case "PREPARE_ALLOCATION" -> {
                        OfferPolicy policy =
                            Objects.requireNonNull(command.offerPolicy(), "offerPolicy");
                        int totalDed =
                            command.dedicatedAllocationTotal() == null
                                ? 0
                                : command.dedicatedAllocationTotal();
                        int laneDed = split(totalDed, laneCount, currentLaneId);
                        Integer laneCap =
                            command.totalQuantityCap() == null
                                ? null
                                : split(command.totalQuantityCap(), laneCount, currentLaneId);
                        yield laneEngine.prepareDedicatedAllocation(
                            laneKey,
                            lease.epoch(),
                            lease.ownerInstanceId(),
                            laneOpId,
                            policy.categoryId(),
                            policy.offerId(),
                            laneDed,
                            laneCap,
                            now);
                      }
                      case "ACTIVATE_POLICY" -> {
                        OfferPolicy policy =
                            Objects.requireNonNull(command.offerPolicy(), "offerPolicy");
                        yield laneEngine.activateOfferPolicy(
                            laneKey, lease.epoch(), lease.ownerInstanceId(), laneOpId, policy, now);
                      }
                      case "CLOSE_CAMPAIGN" ->
                          laneEngine.closeCampaign(
                              laneKey,
                              lease.epoch(),
                              lease.ownerInstanceId(),
                              laneOpId,
                              Objects.requireNonNull(command.campaignId(), "campaignId"),
                              now);
                      default ->
                          throw new InventoryDomainException(
                              InventoryErrorCode.INVALID_REQUEST,
                              "Unknown policy action: " + action);
                    };
                if (batch.isPresent()) {
                  boolean ack = fifoQueue.sendMutationBatch(batch.get(), clock.instant());
                  if (!ack) {
                    throw new InventoryDomainException(
                        InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                        "SQS FIFO handoff failed for policy action " + action);
                  }
                  laneEngine.markDurableAck(laneKey, lease.epoch(), batch.get().toSeq());
                  return true;
                }
                return false;
              });
      if (laneUpdated) {
        updated++;
      }
    }
    return new ConfigurePolicyResult(
        command.operationId(), action, command.performanceId(), updated);
  }

  private static int split(int total, int laneCount, int laneId) {
    int base = total / laneCount;
    int rem = Math.abs(total % laneCount);
    int sign = total < 0 ? -1 : 1;
    return base + (laneId < rem ? sign : 0);
  }
}
