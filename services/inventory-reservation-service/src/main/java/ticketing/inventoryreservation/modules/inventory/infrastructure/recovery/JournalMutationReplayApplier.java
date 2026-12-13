package ticketing.inventoryreservation.modules.inventory.infrastructure.recovery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Deterministic per-mutation-type state transition applier reconstructing all authoritative lane
 * buckets, policies, quotas, customer allowances, guards, permits, and reservation projections from
 * durable DynamoDB journal records.
 */
final class JournalMutationReplayApplier {
  private final ObjectMapper objectMapper;

  JournalMutationReplayApplier(ObjectMapper objectMapper) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  void apply(ReconstructedLaneAccumulator st, MutationRecord rec) {
    JsonNode detail = parseJson(rec.detailJson());
    switch (rec.mutationType()) {
      case INIT_CAPACITY -> applyInitCapacity(st, rec, detail);
      case PREPARE_ALLOCATION -> applyPrepareAllocation(st, rec, detail);
      case ACTIVATE_POLICY -> applyActivatePolicy(st, rec);
      case CLOSE_CAMPAIGN -> applyCloseCampaign(st, rec, detail);
      case RESERVE -> applyReserve(st, rec);
      case COMMIT -> applyCommit(st, rec);
      case RELEASE, RELEASE_RETIRE -> applyRelease(st, rec);
      case FINALIZE_GUARD -> applyFinalizeGuard(st, rec, detail);
      case RESTORE, RETIRE -> applyRestoreOrRetire(st, rec);
      case TRANSFER_SOURCE_DEBIT -> applyTransferDebit(st, rec, detail);
      case TRANSFER_DEST_CREDIT -> applyTransferCredit(st, rec, detail);
      case COMPLETE_TRANSFER_IN_TRANSIT -> applyTransferComplete(st, rec, detail);
      case INSTALL_BINDING -> applyInstallBinding(st, rec, detail);
      case REVOKE_BINDING -> applyRevokeBinding(st, rec, detail);
      case FENCE_LANE -> {
        // Control fence marker does not mutate inventory buckets
      }
      case CANCEL_PERFORMANCE -> applyCancelPerformance(st, rec);
    }
    st.sequence = rec.sequence();
    st.endHash = rec.endHash();
  }

  private void applyInitCapacity(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    detail
        .path("capacities")
        .properties()
        .forEach(
            e -> {
              UUID catId = UUID.fromString(e.getKey());
              int cap = e.getValue().asInt();
              st.effectiveCapacity.put(catId, cap);
              st.general.put(catId, cap);
              st.held.putIfAbsent(catId, 0);
              st.sold.putIfAbsent(catId, 0);
              st.retired.putIfAbsent(catId, 0);
              st.inTransit.putIfAbsent(catId, 0);
            });
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|INITIALIZED");
  }

  private void applyPrepareAllocation(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    UUID catId = UUID.fromString(detail.get("categoryId").asText());
    UUID offerId = UUID.fromString(detail.get("offerId").asText());
    int delta = detail.path("dedicatedDelta").asInt(0);
    if (delta != 0) {
      st.general.put(catId, st.general.getOrDefault(catId, 0) - delta);
      st.dedicated.put(offerId, st.dedicated.getOrDefault(offerId, 0) + delta);
    }
    st.offerCategory.put(offerId, catId);
    if (detail.hasNonNull("quantityCap")) {
      int newCap = detail.get("quantityCap").asInt();
      Integer prevCap = st.quotaTarget.get(offerId);
      Integer curRem = st.remainingQuota.get(offerId);
      if (prevCap != null && curRem != null) {
        st.remainingQuota.put(offerId, curRem + (newCap - prevCap));
      } else {
        st.remainingQuota.put(offerId, newCap);
      }
      st.quotaTarget.put(offerId, newCap);
    } else {
      st.remainingQuota.remove(offerId);
      st.quotaTarget.remove(offerId);
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|PREPARED");
  }

  private void applyActivatePolicy(ReconstructedLaneAccumulator st, MutationRecord rec) {
    OfferPolicy pol = fromJson(rec.detailJson(), OfferPolicy.class);
    st.offerPolicies.put(pol.offerId(), pol);
    st.offerCategory.put(pol.offerId(), pol.categoryId());
    if (pol.quantityCap() != null) {
      int newCap = pol.quantityCap();
      Integer prevCap = st.quotaTarget.get(pol.offerId());
      Integer curRem = st.remainingQuota.get(pol.offerId());
      if (prevCap != null && curRem != null) {
        st.remainingQuota.put(pol.offerId(), curRem + (newCap - prevCap));
      } else if (curRem == null) {
        st.remainingQuota.put(pol.offerId(), newCap);
      }
      st.quotaTarget.put(pol.offerId(), newCap);
    } else {
      st.remainingQuota.remove(pol.offerId());
      st.quotaTarget.remove(pol.offerId());
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|ACTIVATED");
  }

  private void applyCloseCampaign(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    UUID campId = UUID.fromString(detail.get("campaignId").asText());
    for (Map.Entry<UUID, OfferPolicy> e : List.copyOf(st.offerPolicies.entrySet())) {
      OfferPolicy pol = e.getValue();
      if (pol.campaignId().equals(campId)) {
        int availD = st.dedicated.getOrDefault(pol.offerId(), 0);
        if (availD > 0) {
          st.dedicated.put(pol.offerId(), 0);
          st.general.put(pol.categoryId(), st.general.getOrDefault(pol.categoryId(), 0) + availD);
        }
        st.offerPolicies.put(pol.offerId(), pol.deactivated());
      }
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|CLOSED");
  }

  private void applyReserve(ReconstructedLaneAccumulator st, MutationRecord rec) {
    ReservationSnapshot raw = fromJson(rec.detailJson(), ReservationSnapshot.class);
    ReservationSnapshot held =
        raw.status() == ReservationStatus.PROVISIONAL
            ? withStatus(raw, ReservationStatus.HELD)
            : raw;
    int totalQty = 0;
    for (ReservationLine ln : held.lines()) {
      totalQty += ln.quantity();
      if (ln.sourceType() == InventorySourceType.GENERAL) {
        st.general.put(
            ln.categoryId(), st.general.getOrDefault(ln.categoryId(), 0) - ln.quantity());
      } else {
        st.dedicated.put(ln.offerId(), st.dedicated.getOrDefault(ln.offerId(), 0) - ln.quantity());
      }
      st.held.put(ln.categoryId(), st.held.getOrDefault(ln.categoryId(), 0) + ln.quantity());
      Integer remQ = st.remainingQuota.get(ln.offerId());
      if (remQ != null) {
        st.remainingQuota.put(ln.offerId(), remQ - ln.quantity());
      }
    }
    adjustCustomerAllowance(st, held.campaignId(), held.customerId(), totalQty);
    st.activeGuards.put(held.customerId(), held.reservationId());
    if (held.permitBindingKey() != null && !held.permitBindingKey().isBlank()) {
      st.permitBindings.put(held.permitBindingKey(), "CONSUMED:" + held.reservationId());
    }
    st.reservations.put(held.reservationId(), held);
    String summary =
        held.reservationId()
            + "|"
            + held.epoch()
            + "|"
            + held.sequence()
            + "|"
            + held.acceptedAt().toEpochMilli()
            + "|"
            + held.checkoutDeadline().toEpochMilli()
            + "|"
            + held.status().name();
    st.idemRecords.put(held.idempotencyKey(), held.canonicalFingerprint() + "|" + summary);
  }

  private void applyCommit(ReconstructedLaneAccumulator st, MutationRecord rec) {
    ReservationSnapshot committed =
        withStatus(
            fromJson(rec.detailJson(), ReservationSnapshot.class), ReservationStatus.COMMITTED);
    for (ReservationLine ln : committed.lines()) {
      st.held.put(ln.categoryId(), st.held.getOrDefault(ln.categoryId(), 0) - ln.quantity());
      st.sold.put(ln.categoryId(), st.sold.getOrDefault(ln.categoryId(), 0) + ln.quantity());
    }
    st.reservations.put(committed.reservationId(), committed);
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|COMMITTED");
  }

  private void applyRelease(ReconstructedLaneAccumulator st, MutationRecord rec) {
    ReservationSnapshot released =
        withStatus(
            fromJson(rec.detailJson(), ReservationSnapshot.class), ReservationStatus.RELEASED);
    boolean stillSellable = rec.mutationType() == MutationType.RELEASE;
    int totalQty = 0;
    for (ReservationLine ln : released.lines()) {
      totalQty += ln.quantity();
      st.held.put(ln.categoryId(), st.held.getOrDefault(ln.categoryId(), 0) - ln.quantity());
      restoreOrRetireLine(st, ln, stillSellable);
    }
    adjustCustomerAllowance(st, released.campaignId(), released.customerId(), -totalQty);
    if (released.reservationId().equals(st.activeGuards.get(released.customerId()))) {
      st.activeGuards.remove(released.customerId());
    }
    st.reservations.put(released.reservationId(), released);
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|RELEASED");
  }

  private void applyFinalizeGuard(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    UUID custId = UUID.fromString(detail.get("customerId").asText());
    UUID resId = UUID.fromString(detail.get("reservationId").asText());
    if (resId.equals(st.activeGuards.get(custId))) {
      st.activeGuards.remove(custId);
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|FINALIZED");
  }

  private void applyRestoreOrRetire(ReconstructedLaneAccumulator st, MutationRecord rec) {
    boolean eligible = rec.mutationType() == MutationType.RESTORE;
    ReservationSnapshot updated =
        withStatus(
            fromJson(rec.detailJson(), ReservationSnapshot.class),
            eligible ? ReservationStatus.REFUNDED_RESTORED : ReservationStatus.REFUNDED_RETIRED);
    int totalQty = 0;
    for (ReservationLine ln : updated.lines()) {
      totalQty += ln.quantity();
      st.sold.put(ln.categoryId(), st.sold.getOrDefault(ln.categoryId(), 0) - ln.quantity());
      restoreOrRetireLine(st, ln, eligible);
    }
    if (eligible) {
      adjustCustomerAllowance(st, updated.campaignId(), updated.customerId(), -totalQty);
    }
    st.reservations.put(updated.reservationId(), updated);
    st.appliedOps.put(
        rec.operationId(),
        rec.epoch() + "|" + rec.sequence() + "|" + (eligible ? "RESTORED" : "RETIRED"));
  }

  private void applyTransferDebit(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    UUID catId = UUID.fromString(detail.get("categoryId").asText());
    UUID offerId =
        detail.hasNonNull("offerId") ? UUID.fromString(detail.get("offerId").asText()) : null;
    InventorySourceType src = InventorySourceType.valueOf(detail.get("sourceType").asText());
    int qty = detail.get("quantity").asInt();
    int quotaQty = detail.path("quotaQuantity").asInt(0);
    if (src == InventorySourceType.GENERAL) {
      st.general.put(catId, st.general.getOrDefault(catId, 0) - qty);
    } else if (offerId != null) {
      st.dedicated.put(offerId, st.dedicated.getOrDefault(offerId, 0) - qty);
    }
    if (quotaQty > 0 && offerId != null && st.remainingQuota.containsKey(offerId)) {
      st.remainingQuota.put(offerId, st.remainingQuota.get(offerId) - quotaQty);
    }
    st.inTransit.put(catId, st.inTransit.getOrDefault(catId, 0) + qty);
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|DEBITED");
  }

  private void applyTransferCredit(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    UUID catId = UUID.fromString(detail.get("categoryId").asText());
    UUID offerId =
        detail.hasNonNull("offerId") ? UUID.fromString(detail.get("offerId").asText()) : null;
    InventorySourceType src = InventorySourceType.valueOf(detail.get("sourceType").asText());
    int qty = detail.get("quantity").asInt();
    int quotaQty = detail.path("quotaQuantity").asInt(0);
    st.effectiveCapacity.put(catId, st.effectiveCapacity.getOrDefault(catId, 0) + qty);
    if (src == InventorySourceType.GENERAL) {
      st.general.put(catId, st.general.getOrDefault(catId, 0) + qty);
    } else if (offerId != null) {
      st.dedicated.put(offerId, st.dedicated.getOrDefault(offerId, 0) + qty);
      st.offerCategory.put(offerId, catId);
    }
    if (quotaQty > 0 && offerId != null && st.remainingQuota.containsKey(offerId)) {
      st.remainingQuota.put(offerId, st.remainingQuota.get(offerId) + quotaQty);
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|CREDITED");
  }

  private void applyTransferComplete(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    UUID catId = UUID.fromString(detail.get("categoryId").asText());
    int qty = detail.get("quantity").asInt();
    st.inTransit.put(catId, st.inTransit.getOrDefault(catId, 0) - qty);
    st.effectiveCapacity.put(catId, st.effectiveCapacity.getOrDefault(catId, 0) - qty);
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|COMPLETED");
  }

  private void applyInstallBinding(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    String key = detail.get("bindingKey").asText();
    String value = "ACTIVE";
    if (detail.hasNonNull("customerId")
        && detail.hasNonNull("campaignId")
        && detail.hasNonNull("expiresAtEpochMs")) {
      value =
          "ACTIVE|"
              + detail.get("customerId").asText()
              + "|"
              + detail.get("campaignId").asText()
              + "|"
              + detail.get("expiresAtEpochMs").asLong();
    }
    String existing = st.permitBindings.get(key);
    if (existing == null || "ACTIVE".equals(existing) || existing.startsWith("ACTIVE|")) {
      st.permitBindings.put(key, value);
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|INSTALLED");
  }

  private void applyCancelPerformance(ReconstructedLaneAccumulator st, MutationRecord rec) {
    for (Map.Entry<UUID, OfferPolicy> e : List.copyOf(st.offerPolicies.entrySet())) {
      st.offerPolicies.put(e.getKey(), e.getValue().deactivated());
    }
    st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|CANCELLED");
  }

  private void applyRevokeBinding(
      ReconstructedLaneAccumulator st, MutationRecord rec, JsonNode detail) {
    String key = detail.get("bindingKey").asText();
    String cur = st.permitBindings.get(key);
    if (cur == null || "ACTIVE".equals(cur) || cur.startsWith("ACTIVE|") || "REVOKED".equals(cur)) {
      st.permitBindings.put(key, "REVOKED");
      st.appliedOps.put(rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|UNUSED_REVOKED");
    } else {
      st.appliedOps.put(
          rec.operationId(), rec.epoch() + "|" + rec.sequence() + "|ALREADY_CONSUMED");
    }
  }

  private static void restoreOrRetireLine(
      ReconstructedLaneAccumulator st, ReservationLine ln, boolean sellable) {
    if (!sellable) {
      st.retired.put(ln.categoryId(), st.retired.getOrDefault(ln.categoryId(), 0) + ln.quantity());
      return;
    }
    OfferPolicy pol = st.offerPolicies.get(ln.offerId());
    if (ln.sourceType() == InventorySourceType.DEDICATED && pol != null && pol.active()) {
      st.dedicated.put(ln.offerId(), st.dedicated.getOrDefault(ln.offerId(), 0) + ln.quantity());
    } else {
      st.general.put(ln.categoryId(), st.general.getOrDefault(ln.categoryId(), 0) + ln.quantity());
    }
    Integer remQ = st.remainingQuota.get(ln.offerId());
    if (remQ != null) {
      st.remainingQuota.put(ln.offerId(), remQ + ln.quantity());
    }
  }

  private static void adjustCustomerAllowance(
      ReconstructedLaneAccumulator st, UUID campaignId, UUID customerId, int delta) {
    String campKey = campaignId + ":" + customerId;
    String perfKey = "PERF:" + customerId;
    st.customerAllowanceUsed.put(
        campKey, Math.max(0, st.customerAllowanceUsed.getOrDefault(campKey, 0) + delta));
    st.customerAllowanceUsed.put(
        perfKey, Math.max(0, st.customerAllowanceUsed.getOrDefault(perfKey, 0) + delta));
  }

  private static ReservationSnapshot withStatus(
      ReservationSnapshot snap, ReservationStatus status) {
    return new ReservationSnapshot(
        snap.reservationId(),
        snap.operationId(),
        snap.idempotencyKey(),
        snap.canonicalFingerprint(),
        snap.campaignId(),
        snap.performanceId(),
        snap.customerId(),
        snap.laneId(),
        snap.epoch(),
        snap.sequence(),
        status,
        snap.acceptedAt(),
        snap.checkoutDeadline(),
        snap.lines(),
        snap.permitBindingKey());
  }

  private JsonNode parseJson(String json) {
    try {
      return objectMapper.readTree(json == null || json.isBlank() ? "{}" : json);
    } catch (JsonProcessingException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Corrupt journal detail JSON: " + ex.getMessage());
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Corrupt journal payload for " + type.getSimpleName() + ": " + ex.getMessage());
    }
  }
}
