package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryQuery;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/**
 * Regression test proving CommitReservation and FinalizeReservationGuard dispatched with the same
 * booking saga operationId do not collide in lane :ops idempotency tracking, that out-of-order
 * guard finalization is rejected without deleting the SQS message, and that after commit +
 * finalize-guard the customer guard is genuinely cleared for a subsequent reservation.
 */
final class InventoryCommandDispatcherWorkerTest {

  @Test
  void scopesCommandOperationIdsSoCommitAndFinalizeGuardWithSharedSagaOpIdBothExecute() {
    Instant now = Instant.parse("2026-12-06T00:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    InMemoryLuaLaneEngine laneEngine = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    LeaseOwnershipCoordinator ownership = new LeaseOwnershipCoordinator(journal, "inv-test-1");
    OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(laneEngine, queue, ownership, hash, clock);
    DeterministicLaneStateReconstructor reconstructor =
        new DeterministicLaneStateReconstructor(hash, mapper);

    InitializeInventoryHandler initHandler =
        new InitializeInventoryHandler(laneEngine, publisher, ownership, 60, clock);
    ConfigurePolicyHandler policyHandler =
        new ConfigurePolicyHandler(laneEngine, publisher, ownership, clock);
    ReserveInventoryHandler reserveHandler =
        new ReserveInventoryHandler(laneEngine, publisher, ownership, hash, ids, clock);
    CommitReservationHandler commitHandler =
        new CommitReservationHandler(laneEngine, publisher, ownership, clock);
    FinalizeGuardHandler finalizeGuardHandler =
        new FinalizeGuardHandler(laneEngine, publisher, ownership, clock);
    ReleaseReservationHandler releaseHandler =
        new ReleaseReservationHandler(laneEngine, publisher, ownership, clock);
    RestoreOrRetireHandler restoreOrRetireHandler =
        new RestoreOrRetireHandler(laneEngine, publisher, ownership, clock);
    ExecuteEscrowTransferHandler transferHandler =
        new ExecuteEscrowTransferHandler(laneEngine, publisher, ownership, journal, clock);
    ProcessHandoffHandler handoffHandler =
        new ProcessHandoffHandler(queue, journal, reconstructor, ids, clock);
    RecoverLaneHandler recoverHandler =
        new RecoverLaneHandler(
            laneEngine,
            queue,
            journal,
            handoffHandler,
            reconstructor,
            publisher,
            ids,
            ownership.clockSkewMargin(),
            clock);
    GetPerformanceInventoryHandler queryHandler =
        new GetPerformanceInventoryHandler(laneEngine, journal, clock);

    SqsQueueEnvelopeSupport sqsSupport = new SqsQueueEnvelopeSupport(mock(SqsClient.class), mapper);
    InventoryCommandDispatcherWorker worker =
        new InventoryCommandDispatcherWorker(
            initHandler,
            policyHandler,
            commitHandler,
            finalizeGuardHandler,
            releaseHandler,
            restoreOrRetireHandler,
            transferHandler,
            recoverHandler,
            laneEngine,
            journal,
            ownership,
            sqsSupport,
            mapper,
            clock,
            "inventory-commands.fifo",
            "booking-commands.fifo",
            "catalog-replies.fifo",
            "campaign-replies.fifo",
            30,
            () -> {});

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();

    initHandler.execute(new InitializeInventoryCommand("init-1", perfId, 4, Map.of(catId, 40)));
    OfferPolicy policy =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            500_000L,
            "VND",
            InventorySourceType.GENERAL,
            40,
            now.minusSeconds(60),
            now.plusSeconds(3600),
            now.plusSeconds(3600),
            now.plusSeconds(7200),
            600,
            4,
            4,
            false,
            true);
    policyHandler.execute(
        new ConfigurePolicyCommand("act-1", "ACTIVATE_POLICY", perfId, campId, policy, null, 40));

    var res1 =
        reserveHandler.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "idem-1",
                List.of(new RequestedItem(offerId, 1L, 2)),
                now.plusSeconds(600),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, res1.outcome());
    UUID res1Id = res1.reservationId();

    String sharedSagaOpId = UUID.randomUUID().toString();
    String finalizeBeforeCommitMsg =
        "{\"commandType\":\"FinalizeReservationGuard\",\"operationId\":\""
            + sharedSagaOpId
            + "\",\"payload\":{\"performanceId\":\""
            + perfId
            + "\",\"reservationId\":\""
            + res1Id
            + "\",\"customerId\":\""
            + customerId
            + "\"}}";
    String commitMsg =
        "{\"commandType\":\"CommitReservation\",\"operationId\":\""
            + sharedSagaOpId
            + "\",\"payload\":{\"performanceId\":\""
            + perfId
            + "\",\"reservationId\":\""
            + res1Id
            + "\",\"customerId\":\""
            + customerId
            + "\"}}";

    // Out-of-order FinalizeReservationGuard before CommitReservation must NOT delete SQS message
    assertFalse(worker.handleCommandMessage(finalizeBeforeCommitMsg));

    // CommitReservation succeeds and transitions held -> sold
    assertTrue(worker.handleCommandMessage(commitMsg));
    var invAfterCommit = queryHandler.execute(new GetPerformanceInventoryQuery(perfId)).inventory();
    assertEquals(2, invAfterCommit.categories().get(catId).sold());
    assertEquals(0, invAfterCommit.categories().get(catId).held());

    // FinalizeReservationGuard with the EXACT SAME saga operationId must NOT collide with
    // CommitReservation in :ops; it must clear the customer guard so a second reservation succeeds!
    assertTrue(worker.handleCommandMessage(finalizeBeforeCommitMsg));

    // Replays of both commands with the same saga operationId remain safely idempotent
    assertTrue(worker.handleCommandMessage(commitMsg));
    assertTrue(worker.handleCommandMessage(finalizeBeforeCommitMsg));
    var invAfterReplay = queryHandler.execute(new GetPerformanceInventoryQuery(perfId)).inventory();
    assertEquals(2, invAfterReplay.categories().get(catId).sold());

    // Customer can now place a second reservation on the same performance because guard was cleared
    var res2 =
        reserveHandler.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "idem-2",
                List.of(new RequestedItem(offerId, 1L, 1)),
                now.plusSeconds(600),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, res2.outcome());

    // During transient failover FENCING, RestoreOrRetireInventory(eligibleForResale=false) MUST NOT
    // be silently dropped (must return false so SQS retries after failover recovery,
    // AUD-07/AUD-10).
    LaneKey laneKey = new LaneKey(perfId, res1.laneId());
    var activeLease = journal.findLeaseFresh(laneKey).orElseThrow();
    journal.transitionLaneState(
        laneKey,
        activeLease.epoch(),
        activeLease.version(),
        LaneLifecycleState.ACTIVE,
        LaneLifecycleState.FENCING,
        now);
    ownership.invalidateLocalLease(laneKey);
    laneEngine.fenceLane(laneKey, activeLease.epoch(), now);
    String postCancelRetireMsg =
        "{\"commandType\":\"RestoreOrRetireInventory\",\"operationId\":\""
            + UUID.randomUUID()
            + "\",\"payload\":{\"performanceId\":\""
            + perfId
            + "\",\"reservationId\":\""
            + res1Id
            + "\",\"eligibleForResale\":false}}";
    assertFalse(worker.handleCommandMessage(postCancelRetireMsg));

    // Only once the lane is permanently CANCELLED (organizer cancellation barrier completed) does
    // post-cancellation RestoreOrRetireInventory(eligibleForResale=false) acknowledge cleanly.
    var fencingLease = journal.findLeaseFresh(laneKey).orElseThrow();
    journal.transitionLaneState(
        laneKey,
        fencingLease.epoch(),
        fencingLease.version(),
        LaneLifecycleState.FENCING,
        LaneLifecycleState.CANCELLED,
        now);
    laneEngine.cancelLane(laneKey, fencingLease.epoch(), now);
    assertTrue(worker.handleCommandMessage(postCancelRetireMsg));
  }
}
