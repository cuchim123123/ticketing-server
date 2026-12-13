package ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

public final class ConfigurePolicyHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final Optional<InventoryJournalStorePort> journalStore;
  private final PeerLaneGatewayPort peerGateway;
  private final Clock clock;

  public ConfigurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      Clock clock) {
    this(laneEngine, publisher, ownership, null, null, clock);
  }

  public ConfigurePolicyHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      InventoryJournalStorePort journalStore,
      PeerLaneGatewayPort peerGateway,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.journalStore = Optional.ofNullable(journalStore);
    this.peerGateway = peerGateway;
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
    int startLane = command.targetLaneId() != null ? command.targetLaneId() : 0;
    int endLaneExclusive = command.targetLaneId() != null ? startLane + 1 : laneCount;
    if (startLane < 0 || startLane >= laneCount) {
      throw new InventoryDomainException(
          InventoryErrorCode.INVALID_REQUEST, "Invalid targetLaneId=" + startLane);
    }
    int updated = 0;
    for (int laneId = startLane; laneId < endLaneExclusive; laneId++) {
      LaneKey laneKey = new LaneKey(command.performanceId(), laneId);
      if (command.targetLaneId() == null && tryDelegateToPeer(laneKey, command, laneId, now)) {
        updated++;
        continue;
      }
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
              if (command.dedicatedAllocationTotal() != null) {
                lanePolicy =
                    lanePolicy.withDedicatedAllocation(
                        split(command.dedicatedAllocationTotal(), laneCount, laneId));
              }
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

  private boolean tryDelegateToPeer(
      LaneKey laneKey, ConfigurePolicyCommand command, int laneId, Instant now) {
    if (peerGateway == null
        || journalStore.isEmpty()
        || ownership.hasFreshLocalOwnership(laneKey, now)) {
      return false;
    }
    Optional<LaneLease> leaseOpt = journalStore.get().findLeaseFresh(laneKey);
    if (leaseOpt.isEmpty()) {
      return false;
    }
    LaneLease lease = leaseOpt.get();
    if (!lease.isValidAt(now)
        || ownership.ownerInstanceId().equals(lease.ownerInstanceId())
        || lease.ownerEndpoint().isBlank()
        || lease.ownerEndpoint().equals(ownership.ownerEndpoint())) {
      return false;
    }
    boolean ok =
        peerGateway.forwardConfigureSingleLane(
            lease.ownerEndpoint(),
            new PeerLaneGatewayPort.SingleLanePolicyPayload(
                command.operationId(),
                command.action(),
                command.performanceId(),
                command.campaignId(),
                command.offerPolicy(),
                command.dedicatedAllocationTotal(),
                command.totalQuantityCap(),
                laneId));
    if (!ok) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer replica rejected single-lane policy update for " + laneKey.fifoGroupId());
    }
    return true;
  }

  private static int split(int total, int laneCount, int laneId) {
    int base = total / laneCount;
    int rem = Math.abs(total % laneCount);
    int sign = total < 0 ? -1 : 1;
    return base + (laneId < rem ? sign : 0);
  }
}
