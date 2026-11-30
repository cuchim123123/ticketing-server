package ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReservationLineView;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.LaneRouter;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * ADR-01 Flash-Sale Reservation Hot Path: 1) Deterministic lane assignment hash(performanceId,
 * customerId) % laneCount. 2) Atomic Redis Lua execution recording logical time t & frozen
 * checkoutDeadline = t + D <= K. 3) Single ordered SQS FIFO SendMessage(MUTATION_BATCH) with stable
 * groupId = performance:lane. 4) Return 201 HELD ONLY after positive SQS ACK while lease remains
 * valid; otherwise 202 PROCESSING. ZERO synchronous DynamoDB writes and ZERO synchronous Kafka
 * publishes on this path.
 */
public final class ReserveInventoryHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final HashPort hashPort;
  private final InventoryIdGenerator idGenerator;
  private final Clock clock;

  public ReserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ReserveInventoryResult handle(ReserveInventoryCommand command) {
    Objects.requireNonNull(command, "command required");
    int laneCount = laneEngine.configuredLaneCount(command.performanceId());
    if (laneCount <= 0) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Performance inventory is not initialized: " + command.performanceId());
    }
    LaneKey laneKey =
        LaneRouter.assignLane(command.performanceId(), command.customerId(), laneCount);
    String scopedIdemKey = command.customerId() + ":RESERVE:" + command.idempotencyKey().trim();
    String fingerprint = canonicalFingerprint(command);
    String operationId = "OP-" + hashPort.sha256Hex(scopedIdemKey).substring(0, 24);
    UUID candidateReservationId = idGenerator.nextId();

    return laneEngine.executeSerialized(
        laneKey,
        () -> {
          Instant opNow = clock.instant();
          LaneLease activeLease =
              journalStore
                  .findLease(laneKey)
                  .filter(l -> l.isValidAt(opNow))
                  .orElseThrow(
                      () ->
                          new InventoryDomainException(
                              InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                              "Lane is fenced or has no valid active lease: "
                                  + laneKey.fifoGroupId()));

          LuaReserveExecution exec =
              laneEngine.executeReserveAndFreeze(
                  laneKey,
                  activeLease,
                  command.customerId(),
                  command.campaignId(),
                  scopedIdemKey,
                  fingerprint,
                  operationId,
                  candidateReservationId,
                  command.items(),
                  command.authLeaseExpiresAt(),
                  command.permitBindingKey(),
                  command.permitExpiresAt(),
                  opNow);

          ReservationSnapshot reservation = exec.reservation();
          if (exec.frozenBatch().isEmpty()) {
            // Idempotent replay of an already-acknowledged reservation returns original frozen
            // deadline
            ReserveOutcome outcome =
                reservation.status().name().equals("PROVISIONAL")
                    ? ReserveOutcome.PROCESSING
                    : ReserveOutcome.HELD;
            return toResult(outcome, exec.replayed(), reservation);
          }

          MutationBatch batch = exec.frozenBatch().get();
          boolean brokerAck = fifoQueue.sendMutationBatch(batch, clock.instant());
          Instant afterAck = clock.instant();
          // ADR-01: Must have positive broker ACK while lease is STILL valid; otherwise return
          // PROCESSING
          boolean leaseStillValid =
              journalStore
                  .findLease(laneKey)
                  .filter(l -> l.epoch() == activeLease.epoch() && l.isValidAt(afterAck))
                  .isPresent();
          if (brokerAck && leaseStillValid) {
            laneEngine.markDurableAck(laneKey, activeLease.epoch(), batch.toSeq());
            return toResult(ReserveOutcome.HELD, exec.replayed(), reservation);
          }
          return toResult(ReserveOutcome.PROCESSING, exec.replayed(), reservation);
        });
  }

  private String canonicalFingerprint(ReserveInventoryCommand command) {
    String itemsKey =
        command.items().stream()
            .sorted(Comparator.comparing(RequestedItem::offerId))
            .map(i -> i.offerId() + "@" + i.offerVersion() + "x" + i.quantity())
            .collect(Collectors.joining(","));
    return hashPort.sha256Hex(
        command.customerId()
            + "|"
            + command.campaignId()
            + "|"
            + command.performanceId()
            + "|"
            + itemsKey);
  }

  private static ReserveInventoryResult toResult(
      ReserveOutcome outcome, boolean replayed, ReservationSnapshot r) {
    var lineViews =
        r.lines().stream()
            .map(
                l ->
                    new ReservationLineView(
                        l.offerId(),
                        l.categoryId(),
                        l.quantity(),
                        l.unitPriceMinorUnits(),
                        l.currency(),
                        l.sourceType().name()))
            .toList();
    return new ReserveInventoryResult(
        outcome,
        replayed,
        r.reservationId(),
        r.operationId(),
        r.laneId(),
        r.epoch(),
        r.sequence(),
        r.acceptedAt(),
        r.checkoutDeadline(),
        lineViews);
  }
}
