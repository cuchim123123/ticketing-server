package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Resolves lane/customer identifiers and forwards single-lane SQS commands owned by remote peer
 * replicas through {@link PeerLaneGatewayPort}.
 */
final class InventoryCommandPeerRouter {
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
  private final PeerLaneGatewayPort peerGateway;
  private final Clock clock;

  InventoryCommandPeerRouter(
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      PeerLaneGatewayPort peerGateway,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine);
    this.journalStore = Objects.requireNonNull(journalStore);
    this.ownership = Objects.requireNonNull(ownership);
    this.peerGateway = peerGateway;
    this.clock = Objects.requireNonNull(clock);
  }

  boolean forwardIfOwnedByPeer(LaneKey laneKey, String rawBody) {
    Instant now = clock.instant();
    if (peerGateway == null || ownership.hasFreshLocalOwnership(laneKey, now)) {
      return false;
    }
    Optional<LaneLease> leaseOpt = journalStore.findLeaseFresh(laneKey);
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
    if (!peerGateway.forwardRawCommand(lease.ownerEndpoint(), rawBody)) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer lane owner rejected forwarded SQS command for " + laneKey.fifoGroupId());
    }
    return true;
  }

  int resolveLaneId(JsonNode payload, UUID perfId, UUID resId) {
    if (payload.hasNonNull("laneId")) {
      return payload.get("laneId").asInt();
    }
    var journaled = journalStore.findJournaledReservation(resId);
    if (journaled.isPresent()) {
      return journaled.get().laneId();
    }
    int lanes = laneEngine.configuredLaneCount(perfId);
    for (int l = 0; l < lanes; l++) {
      if (laneEngine.findReservation(new LaneKey(perfId, l), resId).isPresent()) {
        return l;
      }
    }
    throw new IllegalStateException(
        "Unable to resolve laneId for reservation " + resId + " on performance " + perfId);
  }

  UUID resolveCustomerId(JsonNode payload, UUID resId) {
    if (payload.hasNonNull("customerId")) {
      return UUID.fromString(payload.get("customerId").asText());
    }
    return journalStore
        .findJournaledReservation(resId)
        .map(ReservationSnapshot::customerId)
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Unable to resolve customerId for FinalizeReservationGuard resId=" + resId));
  }
}
