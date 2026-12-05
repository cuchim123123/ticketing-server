package ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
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
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

public final class ConfigurePolicyHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final Clock clock;

  public ConfigurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ConfigurePolicyResult execute(ConfigurePolicyCommand command) {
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
      LaneLease lease = ownership.requireOwnedActiveLease(laneKey, now);
      publisher.checkBackpressure(laneKey);
      String laneOpId = command.operationId() + ":lane:" + laneId;

      LaneMutationReceipt receipt =
          switch (action) {
            case "PREPARE_ALLOCATION" -> {
              OfferPolicy policy = Objects.requireNonNull(command.offerPolicy(), "offerPolicy");
              int totalDed =
                  command.dedicatedAllocationTotal() == null
                      ? 0
                      : command.dedicatedAllocationTotal();
              int laneDed = split(totalDed, laneCount, laneId);
              Integer totalCap =
                  command.totalQuantityCap() != null
                      ? command.totalQuantityCap()
                      : policy.quantityCap();
              Integer laneCap = totalCap == null ? null : split(totalCap, laneCount, laneId);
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
              OfferPolicy policy = Objects.requireNonNull(command.offerPolicy(), "offerPolicy");
              // Always disjointly split quantityCap across lanes for BOTH GENERAL and DEDICATED
              // offers so L lanes can never oversell L * cap!
              Integer totalCap =
                  command.totalQuantityCap() != null
                      ? command.totalQuantityCap()
                      : policy.quantityCap();
              Integer laneCap = totalCap == null ? null : split(totalCap, laneCount, laneId);
              OfferPolicy lanePolicy = policy.withQuantityCap(laneCap);
              yield laneEngine.activateOfferPolicy(
                  laneKey, lease.epoch(), lease.ownerInstanceId(), laneOpId, lanePolicy, now);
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
                    InventoryErrorCode.INVALID_REQUEST, "Unknown policy action: " + action);
          };

      if (!receipt.alreadyAcked()) {
        DurablePublishOutcome outcome =
            publisher.awaitDurablePrefix(laneKey, lease, receipt.sequence(), clock.instant());
        if (!outcome.acknowledged()) {
          throw new InventoryDomainException(
              InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
              "SQS FIFO handoff failed for policy action "
                  + action
                  + ": "
                  + outcome.failureReason());
        }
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
