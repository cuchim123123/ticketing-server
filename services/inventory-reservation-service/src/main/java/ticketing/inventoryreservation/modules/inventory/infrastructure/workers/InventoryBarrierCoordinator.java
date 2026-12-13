package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * Coordinates cross-service performance cancellation and reschedule policy-revision barriers on
 * behalf of {@link InventoryCommandDispatcherWorker}.
 */
final class InventoryBarrierCoordinator {
  private static final int MAX_SEAL_DRAIN_ROUNDS = 64;

  private final ConfigurePolicyHandler configurePolicyHandler;
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
  private final DurableMutationPublisherPort publisher;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryIdGenerator idGenerator;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String bookingCommandsQueueName;
  private final String catalogRepliesQueueName;
  private final Runnable drainPersistenceAction;

  InventoryBarrierCoordinator(
      ConfigurePolicyHandler configurePolicyHandler,
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      DurableMutationPublisherPort publisher,
      FifoHandoffQueuePort fifoQueue,
      InventoryIdGenerator idGenerator,
      SqsQueueEnvelopeSupport sqsSupport,
      ObjectMapper objectMapper,
      Clock clock,
      String bookingCommandsQueueName,
      String catalogRepliesQueueName,
      Runnable drainPersistenceAction) {
    this.configurePolicyHandler = Objects.requireNonNull(configurePolicyHandler);
    this.laneEngine = Objects.requireNonNull(laneEngine);
    this.journalStore = Objects.requireNonNull(journalStore);
    this.ownership = Objects.requireNonNull(ownership);
    this.publisher = publisher;
    this.fifoQueue = fifoQueue;
    this.idGenerator = idGenerator;
    this.sqsSupport = Objects.requireNonNull(sqsSupport);
    this.objectMapper = Objects.requireNonNull(objectMapper).copy();
    this.clock = Objects.requireNonNull(clock);
    this.bookingCommandsQueueName = Objects.requireNonNull(bookingCommandsQueueName);
    this.catalogRepliesQueueName = Objects.requireNonNull(catalogRepliesQueueName);
    this.drainPersistenceAction = Objects.requireNonNull(drainPersistenceAction);
  }

  void handleCancellationBarrier(String opId, JsonNode payload) throws JsonProcessingException {
    UUID perfId = UUID.fromString(payload.path("performanceId").asText());
    String reason = payload.path("reason").asText("ORGANIZER_CANCELLED");
    List<LaneLease> perfLeases =
        journalStore.listAllLeases().stream()
            .filter(l -> perfId.equals(l.laneKey().performanceId()))
            .toList();
    int laneCount = Math.max(laneEngine.configuredLaneCount(perfId), perfLeases.size());
    List<LaneKey> allLaneKeys = new ArrayList<>(laneCount);
    for (int l = 0; l < laneCount; l++) {
      allLaneKeys.add(new LaneKey(perfId, l));
    }

    // Phase 1: Flush pending Redis :outbox BEFORE fencing any locally owned lane.
    Instant now = clock.instant();
    if (publisher != null) {
      for (LaneKey lk : allLaneKeys) {
        journalStore
            .findLeaseFresh(lk)
            .filter(
                lease ->
                    lease.state() == LaneLifecycleState.ACTIVE
                        && ownership.ownerInstanceId().equals(lease.ownerInstanceId())
                        && laneEngine.pendingOutboxCount(lk) > 0L)
            .ifPresent(lease -> publisher.flushPending(lk, lease, clock.instant()));
      }
    }

    // Phase 2: Fence + mark Redis CANCELLED + enqueue deterministic SEAL per lane.
    List<LaneLease> activeTargets = new ArrayList<>();
    for (LaneKey lk : allLaneKeys) {
      Optional<LaneLease> leaseOpt = journalStore.findLeaseFresh(lk);
      if (leaseOpt.isEmpty()) {
        continue;
      }
      LaneLease lease = leaseOpt.get();
      if (lease.state() != LaneLifecycleState.CANCELLED
          && lease.state() != LaneLifecycleState.FENCING
          && lease.state() != LaneLifecycleState.SEALING) {
        journalStore.transitionLaneState(
            lk, lease.epoch(), lease.version(), lease.state(), LaneLifecycleState.FENCING, now);
      }
      ownership.invalidateLocalLease(lk);
      if (publisher != null) {
        publisher.resetLane(lk);
      }
      laneEngine.cancelLane(lk, lease.epoch(), clock.instant());
      LaneLease latest = journalStore.findLeaseFresh(lk).orElse(lease);
      activeTargets.add(latest);
      if (fifoQueue != null) {
        JournalCheckpoint cp =
            journalStore.getOrInitCheckpoint(lk, latest.epoch(), clock.instant());
        if (!cp.sealed()) {
          UUID sealId =
              idGenerator != null
                  ? idGenerator.deterministicUuid(
                      "cancel-seal:" + lk.fifoGroupId() + ":e" + latest.epoch())
                  : UUID.nameUUIDFromBytes(
                      ("cancel-seal:" + lk.fifoGroupId() + ":e" + latest.epoch())
                          .getBytes(java.nio.charset.StandardCharsets.UTF_8));
          boolean sent =
              fifoQueue.sendSeal(
                  new SealMarker(lk, latest.epoch(), sealId, clock.instant()), clock.instant());
          if (!sent) {
            throw new InventoryDomainException(
                InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                "Failed to enqueue cancellation SEAL for lane " + lk.fifoGroupId());
          }
        }
      }
    }

    // Phase 3: Drain until every lane checkpoint is durably SEALED, then transition to CANCELLED.
    for (int round = 0; round < MAX_SEAL_DRAIN_ROUNDS; round++) {
      drainPersistenceAction.run();
      if (fifoQueue == null || allLanesSealed(activeTargets)) {
        break;
      }
    }
    if (fifoQueue != null && !allLanesSealed(activeTargets)) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Cancellation barrier awaiting durable SEAL across all lanes for performance " + perfId);
    }
    Instant cancelTime = clock.instant();
    for (LaneLease target : activeTargets) {
      LaneLease cur = journalStore.findLeaseFresh(target.laneKey()).orElse(target);
      if (cur.state() != LaneLifecycleState.CANCELLED) {
        journalStore.transitionLaneState(
            cur.laneKey(),
            cur.epoch(),
            cur.version(),
            cur.state(),
            LaneLifecycleState.CANCELLED,
            cancelTime);
      }
    }

    // Phase 4: Strongly consistent base-table enumeration + O(1) performance-scoped booking
    // command.
    List<ReservationSnapshot> sealed = journalStore.enumeratePerformanceReservations(perfId);
    List<String> reservationIds = sealed.stream().map(r -> r.reservationId().toString()).toList();
    sqsSupport.sendFifoOrThrow(
        catalogRepliesQueueName,
        perfId.toString(),
        "cancel-ack-inv-" + perfId,
        sqsSupport.buildReplyJson(
            "CancellationBarrierAck", perfId.toString(), "INVENTORY", opId, reservationIds));
    if (!sealed.isEmpty()) {
      Map<String, Object> cancelCmd = new LinkedHashMap<>();
      cancelCmd.put("performanceId", perfId.toString());
      cancelCmd.put("reason", reason);
      cancelCmd.put("sealedReservationCount", sealed.size());
      sqsSupport.sendFifoOrThrow(
          bookingCommandsQueueName,
          perfId.toString(),
          "org-cancel-" + perfId + "-" + opId,
          sqsSupport.buildCommandJson(
              "HandleOrganizerCancellation", objectMapper.writeValueAsString(cancelCmd), opId));
    }
  }

  private boolean allLanesSealed(List<LaneLease> targets) {
    Instant now = clock.instant();
    for (LaneLease target : targets) {
      if (!journalStore.getOrInitCheckpoint(target.laneKey(), target.epoch(), now).sealed()) {
        return false;
      }
    }
    return true;
  }

  void handlePerformancePolicyRevision(String opId, JsonNode payload)
      throws JsonProcessingException {
    UUID perfId = UUID.fromString(payload.path("performanceId").asText());
    Instant newLastSellableAt =
        payload.hasNonNull("lastSellableAt")
            ? Instant.parse(payload.get("lastSellableAt").asText())
            : null;
    Instant newCheckInClosesAt =
        payload.hasNonNull("checkInClosesAt")
            ? Instant.parse(payload.get("checkInClosesAt").asText())
            : null;
    if (newLastSellableAt != null && newCheckInClosesAt != null) {
      journalStore.savePerformanceCutoffs(
          new PerformanceCutoffRecord(perfId, newLastSellableAt, newCheckInClosesAt));
    } else if (newLastSellableAt != null || newCheckInClosesAt != null) {
      journalStore
          .findPerformanceCutoffs(perfId)
          .ifPresent(
              cur ->
                  journalStore.savePerformanceCutoffs(
                      new PerformanceCutoffRecord(
                          perfId,
                          newLastSellableAt != null ? newLastSellableAt : cur.lastSellableAt(),
                          newCheckInClosesAt != null
                              ? newCheckInClosesAt
                              : cur.checkInClosesAt())));
    }
    int lanes = laneEngine.configuredLaneCount(perfId);
    if (lanes > 0) {
      var snapOpt = laneEngine.snapshotLaneCompact(new LaneKey(perfId, 0));
      if (snapOpt.isPresent()) {
        int idx = 0;
        for (OfferPolicy p : snapOpt.get().offerPolicies().values()) {
          if (!p.active()) {
            continue;
          }
          OfferPolicy revised =
              new OfferPolicy(
                  p.offerId(),
                  p.campaignId(),
                  p.performanceId(),
                  p.categoryId(),
                  p.offerVersion() + 1L,
                  p.priceMinorUnits(),
                  p.currency(),
                  p.sourceType(),
                  p.quantityCap(),
                  p.startsAt(),
                  p.endsAt(),
                  newLastSellableAt != null ? newLastSellableAt : p.lastSellableAt(),
                  newCheckInClosesAt != null ? newCheckInClosesAt : p.checkInClosesAt(),
                  p.checkoutDurationSeconds(),
                  p.customerLimit(),
                  p.performanceCustomerLimit(),
                  p.requiresPermit(),
                  true,
                  p.visibility(),
                  p.eligibleCustomerGroupIds(),
                  p.dedicatedAllocation());
          configurePolicyHandler.execute(
              new ConfigurePolicyCommand(
                  opId + "-rev-" + idx++,
                  "ACTIVATE_POLICY",
                  perfId,
                  p.campaignId(),
                  revised,
                  null,
                  null));
        }
      }
    }
    sqsSupport.sendFifoOrThrow(
        catalogRepliesQueueName,
        perfId.toString(),
        "resched-ack-inv-" + perfId + "-" + opId,
        sqsSupport.buildReplyJson(
            "RescheduleBarrierAck", perfId.toString(), "INVENTORY", opId, List.of()));
  }
}
