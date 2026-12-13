package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.BasketDemandPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * In-memory Lua behavioral simulator for reservation acceptance and post-reservation lifecycle
 * transitions (commit, release, guard finalization, and post-commit restore/retire).
 */
final class InMemoryReservationSimulator {
  private final HashPort hashPort;
  private final RedisLaneCodec codec;
  private final Map<String, ReservationSnapshot> globalOperations;

  InMemoryReservationSimulator(
      HashPort hashPort, RedisLaneCodec codec, Map<String, ReservationSnapshot> globalOperations) {
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
    this.codec = Objects.requireNonNull(codec, "codec required");
    this.globalOperations = Objects.requireNonNull(globalOperations, "globalOperations required");
  }

  LuaReserveExecution executeReserveAndFreeze(
      InMemoryLaneSlot slot,
      LaneLease lease,
      UUID customerId,
      UUID campaignId,
      String idempotencyKey,
      String canonicalFingerprint,
      String operationId,
      UUID candidateReservationId,
      List<RequestedItem> items,
      Instant authLeaseExpiresAt,
      String permitBindingKey,
      Instant permitExpiresAt,
      Set<String> verifiedCallerGroups,
      Instant now) {
    slot.lock.lock();
    try {
      slot.requireActiveOwner(lease.epoch(), lease.ownerInstanceId());
      if (now.isAfter(lease.leaseNotAfter())) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, "Lane lease expired");
      }

      InMemoryLaneSlot.IdemRecord existingIdem = slot.idempotency.get(idempotencyKey);
      if (existingIdem != null) {
        if (!existingIdem.fingerprint().equals(canonicalFingerprint)) {
          throw new InventoryDomainException(
              InventoryErrorCode.IDEMPOTENCY_CONFLICT,
              "Idempotency key reused with conflicting payload");
        }
        ReservationSnapshot existingSnap = slot.reservations.get(existingIdem.reservationId());
        if (existingSnap == null) {
          throw new InventoryDomainException(
              InventoryErrorCode.RESERVATION_NOT_FOUND, "Replayed reservation missing");
        }
        boolean alreadyAcked =
            (existingSnap.epoch() < lease.epoch() || existingSnap.sequence() <= slot.ackedSequence)
                && existingSnap.status() != ReservationStatus.PROVISIONAL;
        return new LuaReserveExecution(
            true, alreadyAcked, existingSnap.epoch(), existingSnap.sequence(), existingSnap);
      }

      if (slot.activeGuardsByCustomer.containsKey(customerId)) {
        throw new InventoryDomainException(
            InventoryErrorCode.UNRESOLVED_RESERVATION_EXISTS,
            "Customer already has an active unresolved reservation");
      }

      List<BasketDemandPolicy.LineRequest> lineReqs =
          items.stream()
              .map(
                  i ->
                      new BasketDemandPolicy.LineRequest(
                          i.offerId(), i.offerVersion(), i.quantity()))
              .toList();
      BasketDemandPolicy.AggregatedBasket basket =
          BasketDemandPolicy.aggregate(
              campaignId, slot.laneKey.performanceId(), lineReqs, slot.offerPolicies);
      basket.assertCallerEligible(verifiedCallerGroups);

      Instant checkoutDeadline =
          InMemoryReserveValidator.validateCutoffsAndPermit(
              slot,
              basket,
              lease,
              customerId,
              campaignId,
              authLeaseExpiresAt,
              permitBindingKey,
              permitExpiresAt,
              now);
      InMemoryReserveValidator.validateAllowancesAndStock(slot, basket, campaignId, customerId);

      List<ReservationLine> lines = new ArrayList<>(items.size());
      for (RequestedItem item : items) {
        OfferPolicy pol = slot.offerPolicies.get(item.offerId());
        lines.add(
            new ReservationLine(
                pol.offerId(),
                pol.categoryId(),
                item.quantity(),
                pol.priceMinorUnits(),
                pol.currency(),
                pol.sourceType()));
      }
      InMemoryReserveValidator.applyStockAndAllowanceDeductions(
          slot, basket, campaignId, customerId, candidateReservationId, permitBindingKey);

      long nextSeq = slot.sequence + 1L;
      ReservationSnapshot provisional =
          new ReservationSnapshot(
              candidateReservationId,
              operationId,
              idempotencyKey,
              canonicalFingerprint,
              campaignId,
              slot.laneKey.performanceId(),
              customerId,
              slot.laneKey.laneId(),
              lease.epoch(),
              nextSeq,
              ReservationStatus.PROVISIONAL,
              now,
              checkoutDeadline,
              lines,
              basket.requiresPermit() ? permitBindingKey : null);
      String detailJson = codec.encodeReservationSnapshot(provisional);
      String payloadHash =
          hashPort.sha256Hex("RESERVE:" + operationId + ":" + canonicalFingerprint);

      long seq =
          slot.appendAtomicOutbox(
              lease.ownerInstanceId(),
              operationId,
              MutationType.RESERVE,
              payloadHash,
              now,
              candidateReservationId,
              detailJson,
              hashPort);
      slot.reservations.put(candidateReservationId, provisional);
      slot.seqToReservationId.put(seq, candidateReservationId);
      slot.idempotency.put(
          idempotencyKey,
          new InMemoryLaneSlot.IdemRecord(canonicalFingerprint, candidateReservationId));
      globalOperations.put(operationId, provisional);
      return new LuaReserveExecution(false, false, lease.epoch(), seq, provisional);
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt executeCommit(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now) {
    slot.lock.lock();
    try {
      slot.requireActiveOwner(epoch, ownerInstanceId);
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      ReservationSnapshot cur = requireReservation(slot, reservationId);
      if (cur.status() == ReservationStatus.COMMITTED) {
        boolean acked = slot.sequence <= slot.ackedSequence;
        return new LaneMutationReceipt(
            slot.laneKey, epoch, slot.sequence, true, acked, "COMMITTED");
      }
      if (cur.status() != ReservationStatus.HELD && cur.status() != ReservationStatus.PROVISIONAL) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Cannot commit reservation in status " + cur.status());
      }
      for (ReservationLine ln : cur.lines()) {
        InMemoryLaneSlot.MutableBucket b = slot.buckets.get(ln.categoryId());
        b.held -= ln.quantity();
        b.sold += ln.quantity();
        b.assertConserved();
      }
      ReservationSnapshot committed = InMemoryLaneSlot.withStatus(cur, ReservationStatus.COMMITTED);
      String detailJson = codec.encodeReservationSnapshot(committed);
      String payloadHash = hashPort.sha256Hex("COMMIT:" + operationId + ":" + reservationId);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              MutationType.COMMIT,
              payloadHash,
              now,
              reservationId,
              detailJson,
              hashPort);
      slot.reservations.put(reservationId, committed);
      globalOperations.put(committed.operationId(), committed);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|COMMITTED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "COMMITTED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt executeRelease(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now) {
    slot.lock.lock();
    try {
      slot.requireActiveOwner(epoch, ownerInstanceId);
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      if (releaseAuthorizationId == null || releaseAuthorizationId.isBlank()) {
        throw new InventoryDomainException(
            InventoryErrorCode.MISSING_RELEASE_PROOF, "releaseAuthorizationId required");
      }
      ReservationSnapshot cur = requireReservation(slot, reservationId);
      if (cur.status() == ReservationStatus.RELEASED) {
        boolean acked = slot.sequence <= slot.ackedSequence;
        return new LaneMutationReceipt(slot.laneKey, epoch, slot.sequence, true, acked, "RELEASED");
      }
      if (cur.status() != ReservationStatus.HELD && cur.status() != ReservationStatus.PROVISIONAL) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Cannot release reservation in status " + cur.status());
      }
      int totalQty = 0;
      for (ReservationLine ln : cur.lines()) {
        totalQty += ln.quantity();
        InMemoryLaneSlot.MutableBucket b = slot.buckets.get(ln.categoryId());
        b.held -= ln.quantity();
        InMemoryReserveValidator.restoreOrRetireLine(slot, b, ln, stillSellable);
        b.assertConserved();
      }
      InMemoryReserveValidator.decrementAllowances(
          slot, cur.campaignId(), cur.customerId(), totalQty);
      if (reservationId.equals(slot.activeGuardsByCustomer.get(cur.customerId()))) {
        slot.activeGuardsByCustomer.remove(cur.customerId());
      }
      ReservationSnapshot released = InMemoryLaneSlot.withStatus(cur, ReservationStatus.RELEASED);
      String detailJson = codec.encodeReservationSnapshot(released);
      String payloadHash =
          hashPort.sha256Hex("RELEASE:" + operationId + ":" + reservationId + ":" + stillSellable);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              stillSellable ? MutationType.RELEASE : MutationType.RELEASE_RETIRE,
              payloadHash,
              now,
              reservationId,
              detailJson,
              hashPort);
      slot.reservations.put(reservationId, released);
      globalOperations.put(released.operationId(), released);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|RELEASED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "RELEASED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt executeFinalizeGuard(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now) {
    slot.lock.lock();
    try {
      slot.requireActiveOwner(epoch, ownerInstanceId);
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      ReservationSnapshot cur = requireReservation(slot, reservationId);
      if (cur.status() == ReservationStatus.PROVISIONAL || cur.status() == ReservationStatus.HELD) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Cannot finalize guard while reservation is still " + cur.status());
      }
      if (reservationId.equals(slot.activeGuardsByCustomer.get(customerId))) {
        slot.activeGuardsByCustomer.remove(customerId);
      }
      String detailJson = codec.encodeFinalizeGuardDetail(customerId, reservationId);
      String payloadHash =
          hashPort.sha256Hex(
              "FINALIZE_GUARD:" + operationId + ":" + customerId + ":" + reservationId);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              MutationType.FINALIZE_GUARD,
              payloadHash,
              now,
              reservationId,
              detailJson,
              hashPort);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|FINALIZED");
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, "FINALIZED");
    } finally {
      slot.lock.unlock();
    }
  }

  LaneMutationReceipt executeRestoreOrRetire(
      InMemoryLaneSlot slot,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now) {
    slot.lock.lock();
    try {
      slot.requireActiveOwner(epoch, ownerInstanceId);
      String existingOp = slot.appliedOps.get(operationId);
      if (existingOp != null) {
        return slot.parseReplayReceipt(existingOp);
      }
      ReservationSnapshot cur = requireReservation(slot, reservationId);
      if (cur.status() != ReservationStatus.COMMITTED) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Restore/retire requires COMMITTED status, found " + cur.status());
      }
      int totalQty = 0;
      for (ReservationLine ln : cur.lines()) {
        totalQty += ln.quantity();
        InMemoryLaneSlot.MutableBucket b = slot.buckets.get(ln.categoryId());
        b.sold -= ln.quantity();
        InMemoryReserveValidator.restoreOrRetireLine(slot, b, ln, eligibleForResale);
        b.assertConserved();
      }
      if (eligibleForResale) {
        InMemoryReserveValidator.decrementAllowances(
            slot, cur.campaignId(), cur.customerId(), totalQty);
      }
      ReservationSnapshot updated =
          InMemoryLaneSlot.withStatus(
              cur,
              eligibleForResale
                  ? ReservationStatus.REFUNDED_RESTORED
                  : ReservationStatus.REFUNDED_RETIRED);
      String outcome = eligibleForResale ? "RESTORED" : "RETIRED";
      String detailJson = codec.encodeReservationSnapshot(updated);
      String payloadHash =
          hashPort.sha256Hex("POSTCOMMIT:" + operationId + ":" + reservationId + ":" + outcome);
      long seq =
          slot.appendAtomicOutbox(
              ownerInstanceId,
              operationId,
              eligibleForResale ? MutationType.RESTORE : MutationType.RETIRE,
              payloadHash,
              now,
              reservationId,
              detailJson,
              hashPort);
      slot.reservations.put(reservationId, updated);
      globalOperations.put(updated.operationId(), updated);
      slot.appliedOps.put(operationId, epoch + "|" + seq + "|" + outcome);
      return new LaneMutationReceipt(slot.laneKey, epoch, seq, false, false, outcome);
    } finally {
      slot.lock.unlock();
    }
  }

  private static ReservationSnapshot requireReservation(InMemoryLaneSlot slot, UUID reservationId) {
    ReservationSnapshot cur = slot.reservations.get(reservationId);
    if (cur == null) {
      throw new InventoryDomainException(
          InventoryErrorCode.RESERVATION_NOT_FOUND, "Reservation not found " + reservationId);
    }
    return cur;
  }
}
