package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.TransferStatus;

/**
 * Outbound peer-replica RPC gateway forwarding single-lane mutations to the active lane owner in
 * multi-replica deployments.
 */
public interface PeerLaneGatewayPort {
  record SingleLanePolicyPayload(
      String operationId,
      String action,
      UUID performanceId,
      UUID campaignId,
      OfferPolicy offerPolicy,
      Integer dedicatedAllocationTotal,
      Integer totalQuantityCap,
      int targetLaneId) {}

  record GrantBindingPayload(
      String operationId,
      UUID performanceId,
      int laneId,
      boolean revoke,
      String bindingKey,
      UUID customerId,
      UUID campaignId,
      Instant expiresAt) {}

  record GrantBindingOutcome(String operationId, String bindingKey, String outcome) {}

  record EscrowTransferPayload(
      UUID transferId,
      UUID performanceId,
      int sourceLaneId,
      int destinationLaneId,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity) {}

  record EscrowTransferOutcome(
      UUID transferId,
      TransferStatus status,
      Long sourceDebitEpoch,
      Long sourceDebitSeq,
      Long destCreditEpoch,
      Long destCreditSeq) {}

  boolean forwardConfigureSingleLane(
      String ownerEndpoint, SingleLanePolicyPayload singleLanePayload);

  GrantBindingOutcome forwardManageGrantBinding(String ownerEndpoint, GrantBindingPayload payload);

  EscrowTransferOutcome forwardEscrowTransfer(String ownerEndpoint, EscrowTransferPayload payload);

  boolean forwardRawCommand(String ownerEndpoint, String rawCommandBody);
}
