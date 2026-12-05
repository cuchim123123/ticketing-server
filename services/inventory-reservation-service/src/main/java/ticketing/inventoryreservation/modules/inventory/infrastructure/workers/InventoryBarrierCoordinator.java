package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Coordinates cross-service performance cancellation and reschedule policy-revision barriers on
 * behalf of {@link InventoryCommandDispatcherWorker}.
 */
final class InventoryBarrierCoordinator {
  private final ConfigurePolicyHandler configurePolicyHandler;
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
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
    this.sqsSupport = Objects.requireNonNull(sqsSupport);
    this.objectMapper = Objects.requireNonNull(objectMapper).copy();
    this.clock = Objects.requireNonNull(clock);
    this.bookingCommandsQueueName = Objects.requireNonNull(bookingCommandsQueueName);
    this.catalogRepliesQueueName = Objects.requireNonNull(catalogRepliesQueueName);
    this.drainPersistenceAction = Objects.requireNonNull(drainPersistenceAction);
  }

  void handleCancellationBarrier(String opId, JsonNode payload) throws JsonProcessingException {
    UUID perfId = UUID.fromString(payload.path("performanceId").asText());
    int lanes = laneEngine.configuredLaneCount(perfId);
    Instant now = clock.instant();
    for (int l = 0; l < lanes; l++) {
      LaneKey lk = new LaneKey(perfId, l);
      journalStore
          .findLeaseFresh(lk)
          .ifPresent(
              lease -> {
                if (lease.state() == LaneLifecycleState.ACTIVE) {
                  journalStore.transitionLaneState(
                      lk,
                      lease.epoch(),
                      lease.version(),
                      LaneLifecycleState.ACTIVE,
                      LaneLifecycleState.FENCING,
                      now);
                }
                ownership.invalidateLocalLease(lk);
                laneEngine.fenceLane(lk, lease.epoch(), now);
              });
    }
    drainPersistenceAction.run();
    List<ReservationSnapshot> sealed = journalStore.enumeratePerformanceReservations(perfId);
    List<String> reservationIds = sealed.stream().map(r -> r.reservationId().toString()).toList();
    sqsSupport.sendFifoOrThrow(
        catalogRepliesQueueName,
        perfId.toString(),
        "cancel-ack-inv-" + perfId,
        sqsSupport.buildReplyJson(
            "CancellationBarrierAck", perfId.toString(), "INVENTORY", opId, reservationIds));
    for (ReservationSnapshot res : sealed) {
      sqsSupport.sendFifoOrThrow(
          bookingCommandsQueueName,
          res.reservationId().toString(),
          "org-cancel-" + perfId + "-" + res.reservationId(),
          sqsSupport.buildCommandJson(
              "HandleOrganizerCancellation", objectMapper.writeValueAsString(res), opId));
    }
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
                  true);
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
