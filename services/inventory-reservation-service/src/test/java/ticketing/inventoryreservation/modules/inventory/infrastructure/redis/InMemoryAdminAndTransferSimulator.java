package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * In-memory Lua behavioral simulator for administrative capacity/policy mutations, escrow
 * transfers, and permit grant bindings ({@code @Profile("test")}).
 */
final class InMemoryAdminAndTransferSimulator {
  private final HashPort hashPort;
  private final RedisLaneCodec codec;
  private final InMemoryTransferSimulator transferSimulator;

  InMemoryAdminAndTransferSimulator(HashPort hashPort, RedisLaneCodec codec) {
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
    this.codec = Objects.requireNonNull(codec, "codec required");
    this.transferSimulator = new InMemoryTransferSimulator(this.hashPort, this.codec);
  }

  LaneMutationReceipt initializeCapacity(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now) {
    slot.lock.lock();
    try {
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      for (Map.Entry<UUID, Integer> e : initialGeneralByCategory.entrySet()) {
        if (e.getValue() == null || e.getValue() < 0) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION, "Negative capacity");
        }
      }
      for (Map.Entry<UUID, Integer> e : initialGeneralByCategory.entrySet()) {
        slot.buckets.put(e.getKey(), new InMemoryLaneSlot.MutableBucket(e.getKey(), e.getValue()));
      }
      String detailJson = codec.encodeInitCapacityDetail(initialGeneralByCategory);
      String payloadHash = hashPort.sha256Hex("INIT:" + operationId + ":" + detailJson);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              MutationType.INIT_CAPACITY,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|INITIALIZED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "INITIALIZED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt prepareDedicatedAllocation(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now) {
    slot.lock.lock();
    try {
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      InMemoryLaneSlot.MutableBucket bucket = slot.buckets.get(categoryId);
      if (bucket == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.INVALID_REQUEST, "Unknown category " + categoryId);
      }
      if (dedicatedDelta < 0) {
        throw new InventoryDomainException(
            InventoryErrorCode.INVALID_REQUEST, "Target dedicated allocation cannot be negative");
      }
      int prevTarget = slot.allocTargetByOffer.getOrDefault(offerId, 0);
      int delta = dedicatedDelta - prevTarget;
      if (delta > 0 && bucket.generalAvailable < delta) {
        throw new InventoryDomainException(
            InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient general stock for allocation");
      }
      if (delta < 0 && bucket.dedicatedByOffer.getOrDefault(offerId, 0) < (-delta)) {
        throw new InventoryDomainException(
            InventoryErrorCode.INSUFFICIENT_STOCK,
            "Insufficient unheld dedicated stock to reclaim allocation");
      }
      Integer newRemQuota = null;
      if (quantityCap != null) {
        if (quantityCap < 0) {
          throw new InventoryDomainException(
              InventoryErrorCode.INVALID_REQUEST, "Offer quantityCap cannot be negative");
        }
        Integer prevCap = slot.quotaTargetByOffer.get(offerId);
        Integer curRem = slot.remainingQuotaByOffer.get(offerId);
        if (prevCap != null && curRem != null) {
          newRemQuota = curRem + (quantityCap - prevCap);
          if (newRemQuota < 0) {
            throw new InventoryDomainException(
                InventoryErrorCode.OFFER_CAP_EXCEEDED,
                "Cannot reduce offer quantityCap below consumed reservations");
          }
        } else {
          newRemQuota = quantityCap;
        }
      }
      if (delta != 0) {
        bucket.generalAvailable -= delta;
        bucket.dedicatedByOffer.merge(offerId, delta, Integer::sum);
      }
      slot.allocTargetByOffer.put(offerId, dedicatedDelta);
      slot.offerToCategory.put(offerId, categoryId);
      if (quantityCap != null) {
        slot.remainingQuotaByOffer.put(offerId, newRemQuota);
        slot.quotaTargetByOffer.put(offerId, quantityCap);
      } else {
        slot.remainingQuotaByOffer.remove(offerId);
        slot.quotaTargetByOffer.remove(offerId);
      }
      bucket.assertConserved();

      String detailJson =
          codec.encodePrepareAllocationDetail(categoryId, offerId, delta, quantityCap);
      String payloadHash = hashPort.sha256Hex("PREPARE:" + operationId + ":" + offerId);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              MutationType.PREPARE_ALLOCATION,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|PREPARED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "PREPARED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt activateOfferPolicy(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now) {
    slot.lock.lock();
    try {
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      Integer newRemQuota = null;
      if (policy.quantityCap() != null) {
        int newCap = policy.quantityCap();
        Integer prevCap = slot.quotaTargetByOffer.get(policy.offerId());
        Integer curRem = slot.remainingQuotaByOffer.get(policy.offerId());
        if (prevCap != null && curRem != null) {
          newRemQuota = curRem + (newCap - prevCap);
          if (newRemQuota < 0) {
            throw new InventoryDomainException(
                InventoryErrorCode.OFFER_CAP_EXCEEDED,
                "Cannot reduce offer quantityCap below consumed reservations");
          }
        } else if (curRem != null) {
          newRemQuota = curRem;
        } else {
          newRemQuota = newCap;
        }
      }
      slot.offerPolicies.put(policy.offerId(), policy);
      slot.offerToCategory.put(policy.offerId(), policy.categoryId());
      if (policy.quantityCap() != null) {
        slot.remainingQuotaByOffer.put(policy.offerId(), newRemQuota);
        slot.quotaTargetByOffer.put(policy.offerId(), policy.quantityCap());
      } else {
        slot.remainingQuotaByOffer.remove(policy.offerId());
        slot.quotaTargetByOffer.remove(policy.offerId());
      }
      String detailJson = codec.encodeActivatePolicyDetail(policy);
      String payloadHash =
          hashPort.sha256Hex(
              "ACTIVATE:" + operationId + ":" + policy.offerId() + ":v" + policy.offerVersion());
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              MutationType.ACTIVATE_POLICY,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|ACTIVATED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "ACTIVATED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt closeCampaign(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now) {
    slot.lock.lock();
    try {
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      for (Map.Entry<UUID, OfferPolicy> e : List.copyOf(slot.offerPolicies.entrySet())) {
        OfferPolicy pol = e.getValue();
        if (pol.campaignId().equals(campaignId)) {
          InMemoryLaneSlot.MutableBucket bucket = slot.buckets.get(pol.categoryId());
          if (bucket != null) {
            int rem = bucket.dedicatedByOffer.getOrDefault(pol.offerId(), 0);
            if (rem > 0) {
              bucket.dedicatedByOffer.put(pol.offerId(), 0);
              bucket.generalAvailable += rem;
              bucket.assertConserved();
            }
          }
          slot.offerPolicies.put(pol.offerId(), pol.deactivated());
        }
      }
      String detailJson = codec.encodeCloseCampaignDetail(campaignId);
      String payloadHash = hashPort.sha256Hex("CLOSE:" + operationId + ":" + campaignId);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              MutationType.CLOSE_CAMPAIGN,
              payloadHash,
              now,
              null,
              detailJson,
              hashPort);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|CLOSED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "CLOSED");
    } finally {
      slot.lock.unlock();
    }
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
    return transferSimulator.executeTransferSourceDebit(
        slot,
        epoch,
        ownerInstanceId,
        transferId,
        categoryId,
        offerId,
        sourceType,
        quantity,
        quotaQuantity,
        now);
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
    return transferSimulator.executeTransferDestinationCredit(
        slot,
        epoch,
        ownerInstanceId,
        transferId,
        sourceDebitProof,
        categoryId,
        offerId,
        sourceType,
        quantity,
        quotaQuantity,
        now);
  }

  LaneMutationReceipt executeCompleteTransferInTransit(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      int quantity,
      Instant now) {
    return transferSimulator.executeCompleteTransferInTransit(
        slot, epoch, ownerInstanceId, transferId, categoryId, quantity, now);
  }

  LaneMutationReceipt executeManageGrantBinding(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      UUID customerId,
      UUID campaignId,
      Instant expiresAt,
      Instant now) {
    slot.lock.lock();
    try {
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      slot.requireActiveOwner(epoch, ownerInstanceId);
      String outcome;
      MutationType mutType;
      String cur = slot.permitBindings.get(bindingKey);
      boolean curIsActive = "ACTIVE".equals(cur) || (cur != null && cur.startsWith("ACTIVE|"));
      String bindingValue =
          RedisLaneCodec.encodePermitBindingValue(customerId, campaignId, expiresAt);
      if (revoke) {
        mutType = MutationType.REVOKE_BINDING;
        if (cur == null || curIsActive || "REVOKED".equals(cur)) {
          slot.permitBindings.put(bindingKey, "REVOKED");
          outcome = "UNUSED_REVOKED";
        } else {
          outcome = "ALREADY_CONSUMED";
        }
      } else {
        mutType = MutationType.INSTALL_BINDING;
        if (cur == null || curIsActive) {
          slot.permitBindings.put(bindingKey, bindingValue);
          outcome = "INSTALLED";
        } else {
          outcome = cur;
        }
      }
      String detailJson =
          codec.encodeBindingDetail(bindingKey, revoke, customerId, campaignId, expiresAt);
      String payloadHash =
          hashPort.sha256Hex(
              (revoke ? "REVOKE:" : "INSTALL:")
                  + operationId
                  + ":"
                  + bindingKey
                  + ":"
                  + bindingValue);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId, operationId, mutType, payloadHash, now, null, detailJson, hashPort);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|" + outcome);
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, outcome);
    } finally {
      slot.lock.unlock();
    }
  }
}
