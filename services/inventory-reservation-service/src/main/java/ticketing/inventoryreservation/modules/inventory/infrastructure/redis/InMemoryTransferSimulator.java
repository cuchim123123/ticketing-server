package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;

/**
 * In-memory Lua behavioral simulator for cross-lane escrow transfers ({@code @Profile("test")}).
 */
final class InMemoryTransferSimulator {
  private final HashPort hashPort;
  private final RedisLaneCodec codec;

  InMemoryTransferSimulator(HashPort hashPort, RedisLaneCodec codec) {
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
    this.codec = Objects.requireNonNull(codec, "codec required");
  }

  LaneMutationReceipt executeTransferSourceDebit(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now) {
    slot.lock.lock();
    try {
      String opId = "XFER-DEBIT:" + transferId;
      String existingOp = slot.appliedOps.get(opId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      InMemoryLaneSlot.MutableBucket b = slot.buckets.get(categoryId);
      if (b == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.INVALID_REQUEST, "Unknown category " + categoryId);
      }
      if (sourceType == InventorySourceType.GENERAL) {
        if (b.generalAvailable < quantity) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient general stock for transfer");
        }
      } else if (b.dedicatedByOffer.getOrDefault(offerId, 0) < quantity) {
        throw new InventoryDomainException(
            InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient dedicated stock for transfer");
      }
      if (quotaQuantity > 0 && offerId != null) {
        Integer remQ = slot.remainingQuotaByOffer.get(offerId);
        if (remQ == null || remQ < quotaQuantity) {
          throw new InventoryDomainException(
              InventoryErrorCode.OFFER_CAP_EXCEEDED, "Insufficient offer quota for transfer");
        }
      }
      if (sourceType == InventorySourceType.GENERAL) {
        b.generalAvailable -= quantity;
      } else {
        b.dedicatedByOffer.merge(offerId, -quantity, Integer::sum);
      }
      if (quotaQuantity > 0 && offerId != null && slot.remainingQuotaByOffer.containsKey(offerId)) {
        slot.remainingQuotaByOffer.merge(offerId, -quotaQuantity, Integer::sum);
      }
      b.inTransit += quantity;
      b.assertConserved();

      String detailJson =
          codec.encodeTransferDetail(
              transferId, categoryId, offerId, sourceType, quantity, quotaQuantity, null);
      String payloadHash = hashPort.sha256Hex("XFER_DEBIT:" + transferId + ":" + quantity);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              opId,
              MutationType.TRANSFER_SOURCE_DEBIT,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(opId, epoch + "|" + seq + "|DEBITED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "DEBITED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt executeTransferDestinationCredit(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      String sourceDebitProof,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now) {
    slot.lock.lock();
    try {
      String opId = "XFER-CREDIT:" + transferId;
      String existingOp = slot.appliedOps.get(opId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      if (sourceDebitProof == null || sourceDebitProof.isBlank()) {
        throw new InventoryDomainException(
            InventoryErrorCode.MISSING_SOURCE_DEBIT_PROOF, "Source debit proof required");
      }
      InMemoryLaneSlot.MutableBucket b =
          slot.buckets.computeIfAbsent(
              categoryId, k -> new InMemoryLaneSlot.MutableBucket(categoryId, 0));
      b.effectiveCapacity += quantity;
      if (sourceType == InventorySourceType.GENERAL) {
        b.generalAvailable += quantity;
      } else {
        b.dedicatedByOffer.merge(offerId, quantity, Integer::sum);
        slot.offerToCategory.put(offerId, categoryId);
      }
      if (quotaQuantity > 0 && offerId != null && slot.remainingQuotaByOffer.containsKey(offerId)) {
        slot.remainingQuotaByOffer.merge(offerId, quotaQuantity, Integer::sum);
      }
      b.assertConserved();

      String detailJson =
          codec.encodeTransferDetail(
              transferId,
              categoryId,
              offerId,
              sourceType,
              quantity,
              quotaQuantity,
              sourceDebitProof);
      String payloadHash = hashPort.sha256Hex("XFER_CREDIT:" + transferId + ":" + quantity);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              opId,
              MutationType.TRANSFER_DEST_CREDIT,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(opId, epoch + "|" + seq + "|CREDITED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "CREDITED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt executeCompleteTransferInTransit(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      int quantity,
      Instant now) {
    slot.lock.lock();
    try {
      String opId = "XFER-COMPLETE:" + transferId;
      String existingOp = slot.appliedOps.get(opId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      InMemoryLaneSlot.MutableBucket b = slot.buckets.get(categoryId);
      if (b == null || b.inTransit < quantity || b.effectiveCapacity < quantity) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION,
            "Insufficient in-transit stock to complete transfer " + transferId);
      }
      b.inTransit -= quantity;
      b.effectiveCapacity -= quantity;
      b.assertConserved();

      String detailJson =
          codec.encodeTransferDetail(transferId, categoryId, null, null, quantity, 0, null);
      String payloadHash = hashPort.sha256Hex("XFER_COMPLETE:" + transferId + ":" + quantity);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              opId,
              MutationType.COMPLETE_TRANSFER_IN_TRANSIT,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(opId, epoch + "|" + seq + "|COMPLETED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "COMPLETED");
    } finally {
      slot.lock.unlock();
    }
  }
}
