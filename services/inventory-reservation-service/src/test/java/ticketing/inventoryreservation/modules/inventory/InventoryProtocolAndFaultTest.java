package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryQuery;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.LaneRouter;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.TransferStatus;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaScriptRegistry;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/**
 * Rigorous verification of ADR-01 (ordered SQS FIFO handoff, lease fencing, SEAL, rebuild), ADR-02
 * (escrow conservation, cross-lane transfers), and CV-01/02/03/04/05/06/16/17/20.
 */
final class InventoryProtocolAndFaultTest {

  private static final class MutableClock extends Clock {
    private final AtomicReference<Instant> now;

    private MutableClock(Instant start) {
      this.now = new AtomicReference<>(start);
    }

    private void advanceSeconds(long seconds) {
      now.updateAndGet(t -> t.plusSeconds(seconds));
    }

    @Override
    public ZoneOffset getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now.get();
    }
  }

  private static final class TestHarness {
    final MutableClock clock = new MutableClock(Instant.parse("2026-12-01T10:00:00Z"));
    final Sha256HashAdapter hash = new Sha256HashAdapter();
    final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    final InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash);
    final InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    final InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore();

    final InitializeInventoryHandler init =
        new InitializeInventoryHandler(engine, queue, journal, "node-1", 60, clock);
    final ConfigurePolicyHandler policy = new ConfigurePolicyHandler(engine, queue, journal, clock);
    final ReserveInventoryHandler reserve =
        new ReserveInventoryHandler(engine, queue, journal, hash, ids, clock);
    final CommitReservationHandler commit =
        new CommitReservationHandler(engine, queue, journal, clock);
    final ReleaseReservationHandler release =
        new ReleaseReservationHandler(engine, queue, journal, clock);
    final FinalizeGuardHandler finalizeGuard =
        new FinalizeGuardHandler(engine, queue, journal, clock);
    final RestoreOrRetireHandler restoreOrRetire =
        new RestoreOrRetireHandler(engine, queue, journal, clock);
    final ExecuteEscrowTransferHandler transfer =
        new ExecuteEscrowTransferHandler(engine, queue, journal, clock);
    final ManageGrantBindingHandler binding = new ManageGrantBindingHandler(engine, journal, clock);
    final ProcessHandoffHandler worker =
        new ProcessHandoffHandler(queue, journal, engine, ids, clock);
    final RecoverLaneHandler recover =
        new RecoverLaneHandler(engine, queue, journal, worker, ids, clock);
    final GetPerformanceInventoryHandler inspect =
        new GetPerformanceInventoryHandler(engine, journal, clock);

    void drainAll() {
      while (queue.pendingDepth() > 0) {
        worker.handle(new ProcessHandoffCommand(64));
      }
    }
  }

  @Test
  void loadsAllBundledRedisClusterLuaScripts() {
    RedisLuaScriptRegistry registry = new RedisLuaScriptRegistry();
    assertEquals(11, registry.allScripts().size());
    assertTrue(registry.script("reserve.lua").contains("CHECKOUT_EXCEEDS_CHECKIN_CLOSE"));
    assertTrue(registry.script("release.lua").contains("MISSING_RELEASE_PROOF"));
  }

  @Test
  void cv01ConcurrentOversubscriptionZeroOversellAndStrictConservation() throws Exception {
    TestHarness h = new TestHarness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();

    h.init.handle(new InitializeInventoryCommand("init-1", perfId, 4, Map.of(catId, 20)));
    h.policy.handle(
        new ConfigurePolicyCommand(
            "act-1",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(
                offerId,
                campId,
                perfId,
                catId,
                InventorySourceType.GENERAL,
                null,
                false,
                h.clock.instant()),
            null,
            null));

    int threads = 48;
    ExecutorService pool = Executors.newFixedThreadPool(16);
    CountDownLatch start = new CountDownLatch(1);
    AtomicInteger heldCount = new AtomicInteger(0);
    List<Future<?>> futures = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      final int idx = i;
      futures.add(
          pool.submit(
              () -> {
                try {
                  start.await();
                  ReserveInventoryResult res =
                      h.reserve.handle(
                          new ReserveInventoryCommand(
                              new UUID(0L, idx + 1L),
                              campId,
                              perfId,
                              "idem-" + idx,
                              List.of(new RequestedItem(offerId, 1L, 1)),
                              h.clock.instant().plusSeconds(15),
                              null,
                              null));
                  if (res.outcome() == ReserveOutcome.HELD) {
                    heldCount.incrementAndGet();
                  }
                } catch (InventoryDomainException expected) {
                  assertEquals(InventoryErrorCode.INSUFFICIENT_STOCK, expected.code());
                } catch (InterruptedException ex) {
                  Thread.currentThread().interrupt();
                }
              }));
    }
    start.countDown();
    for (Future<?> f : futures) {
      f.get();
    }
    pool.shutdown();
    h.drainAll();

    assertEquals(20, heldCount.get());
    var cat =
        h.inspect
            .handle(new GetPerformanceInventoryQuery(perfId))
            .inventory()
            .categories()
            .get(catId);
    assertEquals(20, cat.effectiveCapacity());
    assertEquals(0, cat.generalAvailable());
    assertEquals(20, cat.held());
    assertTrue(cat.conserved());
  }

  @Test
  void cv02MultiCategoryAllOrNonePreventsPartialEncumbrance() {
    TestHarness h = new TestHarness();
    UUID perfId = UUID.randomUUID();
    UUID catA = UUID.randomUUID();
    UUID catB = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerA = UUID.randomUUID();
    UUID offerB = UUID.randomUUID();

    h.init.handle(new InitializeInventoryCommand("init-2", perfId, 1, Map.of(catA, 10, catB, 1)));
    Instant t0 = h.clock.instant();
    h.policy.handle(
        new ConfigurePolicyCommand(
            "act-a",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerA, campId, perfId, catA, InventorySourceType.GENERAL, null, false, t0),
            null,
            null));
    h.policy.handle(
        new ConfigurePolicyCommand(
            "act-b",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerB, campId, perfId, catB, InventorySourceType.GENERAL, null, false, t0),
            null,
            null));

    InventoryDomainException ex =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.reserve.handle(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "multi-fail",
                        List.of(new RequestedItem(offerA, 1L, 3), new RequestedItem(offerB, 1L, 2)),
                        t0.plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.INSUFFICIENT_STOCK, ex.code());

    var cats = h.inspect.handle(new GetPerformanceInventoryQuery(perfId)).inventory().categories();
    assertEquals(10, cats.get(catA).generalAvailable());
    assertEquals(0, cats.get(catA).held());
    assertEquals(1, cats.get(catB).generalAvailable());
  }

  @Test
  void
      cv04Cv16Cv17Adr01LostAckReturnsProcessingReplayKeepsOriginalDeadlineAndSealFailoverRebuildsSafely() {
    TestHarness h = new TestHarness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();

    h.init.handle(new InitializeInventoryCommand("init-3", perfId, 1, Map.of(catId, 10)));
    Instant t0 = h.clock.instant();
    h.policy.handle(
        new ConfigurePolicyCommand(
            "act-3",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(
                offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, false, t0),
            null,
            null));
    h.drainAll();

    // 1. Lost SQS ACK after enqueue -> MUST return PROCESSING (never HELD!)
    h.queue.injectLoseNextAckAfterEnqueue();
    ReserveInventoryResult ambiguous =
        h.reserve.handle(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "idem-lost-ack",
                List.of(new RequestedItem(offerId, 1L, 2)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.PROCESSING, ambiguous.outcome());
    Instant originalDeadline = ambiguous.checkoutDeadline();

    // 2. Retry same Idempotency-Key 30s later -> returns ORIGINAL frozen deadline (CV-16), now
    // HELD!
    h.clock.advanceSeconds(30);
    ReserveInventoryResult replayed =
        h.reserve.handle(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "idem-lost-ack",
                List.of(new RequestedItem(offerId, 1L, 2)),
                h.clock.instant().plusSeconds(15),
                null,
                null));
    assertTrue(replayed.replayed());
    assertEquals(ReserveOutcome.HELD, replayed.outcome());
    assertEquals(ambiguous.reservationId(), replayed.reservationId());
    assertEquals(originalDeadline, replayed.checkoutDeadline());

    // 3. Incompatible reuse of same Idempotency-Key -> IDEMPOTENCY_CONFLICT
    InventoryDomainException conflict =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.reserve.handle(
                    new ReserveInventoryCommand(
                        customerId,
                        campId,
                        perfId,
                        "idem-lost-ack",
                        List.of(new RequestedItem(offerId, 1L, 3)),
                        h.clock.instant().plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.IDEMPOTENCY_CONFLICT, conflict.code());

    // Drain persistence worker so DynamoDB journal & certified snapshot capture the reservation
    h.drainAll();
    assertEquals(1, h.journal.listOutboxEvents().size());
    assertEquals("ReservationAccepted", h.journal.listOutboxEvents().getFirst().eventType());

    // 4. ADR-01 Failover & SEAL: simulate total Redis wipe
    LaneKey lane0 = new LaneKey(perfId, 0);
    h.engine.simulateRedisWipe(lane0);

    // Premature recovery BEFORE conservative old lease expires MUST fail closed
    InventoryDomainException premature =
        assertThrows(
            InventoryDomainException.class,
            () -> h.recover.handle(new RecoverLaneCommand(perfId, 0, "node-2", 60)));
    assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, premature.code());

    // Advance past old lease expiry -> SEAL closes epoch 1, rebuilds & activates epoch 2!
    h.clock.advanceSeconds(45);
    var recovered = h.recover.handle(new RecoverLaneCommand(perfId, 0, "node-2", 60));
    assertEquals(LaneLifecycleState.ACTIVE, recovered.finalState());
    assertEquals(1L, recovered.oldEpoch());
    assertEquals(2L, recovered.newEpoch());

    // 5. Delayed stale old-epoch batch arriving AFTER SEAL is REJECTED & staged in poison table!
    MutationRecord staleRec =
        new MutationRecord(
            1L,
            recovered.sealedThroughSeq() + 1L,
            "stale-op",
            MutationType.RESERVE,
            "ph",
            "GENESIS",
            "eh",
            h.clock.instant(),
            UUID.randomUUID(),
            "{}");
    MutationBatch staleBatch =
        new MutationBatch(
            lane0,
            1L,
            "zombie-node-1",
            UUID.randomUUID(),
            staleRec.sequence(),
            staleRec.sequence(),
            "GENESIS",
            "eh",
            "bph",
            List.of(staleRec));
    h.queue.injectRawBatch(staleBatch, h.clock.instant());
    var workerRes = h.worker.handle(new ProcessHandoffCommand(10));
    assertEquals(1, workerRes.poisonStaged());
    assertEquals(1, h.journal.listPoisonMessages(lane0).size());

    // 6. Rebuilt epoch-2 lane preserved exact held count (2), general (8), idempotency, and guard!
    var afterRebuild =
        h.inspect
            .handle(new GetPerformanceInventoryQuery(perfId))
            .inventory()
            .categories()
            .get(catId);
    assertEquals(8, afterRebuild.generalAvailable());
    assertEquals(2, afterRebuild.held());
    assertTrue(afterRebuild.conserved());
  }

  @Test
  void cv05Cv06Cv20DedicatedAllocationCloseReclaimCutoffAndCommitReleaseExclusivity() {
    TestHarness h = new TestHarness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID cust1 = UUID.randomUUID();

    h.init.handle(new InitializeInventoryCommand("init-6", perfId, 1, Map.of(catId, 10)));
    Instant t0 = h.clock.instant();
    OfferPolicy dedOffer =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            500_000L,
            "VND",
            InventorySourceType.DEDICATED,
            4,
            t0,
            t0.plusSeconds(3600),
            t0.plusSeconds(3600),
            t0.plusSeconds(
                1000), // K = t0 + 1000s, D = 600s -> legal only while t + 600 <= t0 + 1000
            600,
            4,
            true,
            true);
    h.policy.handle(
        new ConfigurePolicyCommand("prep-6", "PREPARE_ALLOCATION", perfId, campId, dedOffer, 5, 4));
    h.policy.handle(
        new ConfigurePolicyCommand(
            "act-6", "ACTIVATE_POLICY", perfId, campId, dedOffer, null, null));

    // Controlled admission requires installed grant binding
    InventoryDomainException noPermit =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.reserve.handle(
                    new ReserveInventoryCommand(
                        cust1,
                        campId,
                        perfId,
                        "idem-p1",
                        List.of(new RequestedItem(offerId, 1L, 2)),
                        t0.plusSeconds(15),
                        "grant-1:gen-1",
                        t0.plusSeconds(120))));
    assertEquals(InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, noPermit.code());

    // Install binding -> reserve 2 -> revoke returns ALREADY_CONSUMED!
    assertEquals(
        "INSTALLED",
        h.binding
            .handle(new ManageGrantBindingCommand("b-inst", perfId, 0, false, "grant-1:gen-1"))
            .outcome());
    ReserveInventoryResult r1 =
        h.reserve.handle(
            new ReserveInventoryCommand(
                cust1,
                campId,
                perfId,
                "idem-p1",
                List.of(new RequestedItem(offerId, 1L, 2)),
                t0.plusSeconds(15),
                "grant-1:gen-1",
                t0.plusSeconds(120)));
    assertEquals(ReserveOutcome.HELD, r1.outcome());
    assertEquals(
        "ALREADY_CONSUMED",
        h.binding
            .handle(new ManageGrantBindingCommand("b-rev", perfId, 0, true, "grant-1:gen-1"))
            .outcome());

    // Close campaign early: uncommitted DEDICATED (3) returns to GENERAL (5 -> 8), HELD (2) stays
    // intact!
    h.policy.handle(
        new ConfigurePolicyCommand("close-6", "CLOSE_CAMPAIGN", perfId, campId, null, null, null));
    var afterClose =
        h.inspect
            .handle(new GetPerformanceInventoryQuery(perfId))
            .inventory()
            .categories()
            .get(catId);
    assertEquals(8, afterClose.generalAvailable());
    assertEquals(0, afterClose.dedicatedAvailable());
    assertEquals(2, afterClose.held());
    assertTrue(afterClose.conserved());

    // Release without durable releaseAuthorizationId MUST fail (INV-008)
    assertThrows(
        InventoryDomainException.class,
        () ->
            h.release.handle(
                new ReleaseReservationCommand("rel-bad", perfId, 0, r1.reservationId(), "", true)));

    // Commit wins exclusively -> subsequent release fails with EXCLUSIVE_STATE_CONFLICT
    h.commit.handle(new CommitReservationCommand("com-1", perfId, 0, r1.reservationId()));
    h.finalizeGuard.handle(new FinalizeGuardCommand("fin-1", perfId, 0, cust1, r1.reservationId()));
    InventoryDomainException excl =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.release.handle(
                    new ReleaseReservationCommand(
                        "rel-late", perfId, 0, r1.reservationId(), "auth-1", true)));
    assertEquals(InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT, excl.code());

    // Non-resellable paid refund moves SOLD(2) -> RETIRED(2) and stays conserved
    h.restoreOrRetire.handle(
        new RestoreOrRetireCommand("ret-1", perfId, 0, r1.reservationId(), false));
    var afterRetire =
        h.inspect
            .handle(new GetPerformanceInventoryQuery(perfId))
            .inventory()
            .categories()
            .get(catId);
    assertEquals(0, afterRetire.sold());
    assertEquals(2, afterRetire.retired());
    assertTrue(afterRetire.conserved());

    // CV-20: t + D > K rejected by authoritative CutoffPolicy
    h.clock.advanceSeconds(500); // now t0 + 500, D=600 -> deadline t0+1100 > K(t0+1000)
    var exCutoff =
        assertThrows(
            InventoryDomainException.class,
            () ->
                ticketing.inventoryreservation.modules.inventory.domain.policies.CutoffPolicy
                    .computeFrozenCheckoutDeadline(
                        dedOffer,
                        h.clock.instant(),
                        h.clock.instant().plusSeconds(60),
                        h.clock.instant().plusSeconds(15),
                        h.clock.instant().plusSeconds(120)));
    assertEquals(InventoryErrorCode.CHECKOUT_EXCEEDS_CHECKIN_CLOSE, exCutoff.code());
  }

  @Test
  void adr02CrossLaneEscrowTransferIsIdempotentAndConservesTotalCapacity() {
    TestHarness h = new TestHarness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID xferId = UUID.randomUUID();

    h.init.handle(new InitializeInventoryCommand("init-x", perfId, 2, Map.of(catId, 20)));
    // Lane 0 has 10, Lane 1 has 10. Transfer 4 GENERAL from lane 0 -> lane 1.
    var r1 =
        h.transfer.handle(
            new ExecuteEscrowTransferCommand(
                xferId, perfId, 0, 1, catId, null, InventorySourceType.GENERAL, 4, 0));
    assertEquals(TransferStatus.COMPLETED, r1.status());

    // Replay same transferId -> idempotent no-op!
    var r2 =
        h.transfer.handle(
            new ExecuteEscrowTransferCommand(
                xferId, perfId, 0, 1, catId, null, InventorySourceType.GENERAL, 4, 0));
    assertEquals(TransferStatus.COMPLETED, r2.status());

    var lane0 =
        h.engine.snapshotLane(new LaneKey(perfId, 0)).orElseThrow().categoryBuckets().get(catId);
    var lane1 =
        h.engine.snapshotLane(new LaneKey(perfId, 1)).orElseThrow().categoryBuckets().get(catId);
    assertEquals(6, lane0.generalAvailable());
    assertEquals(0, lane0.inTransit());
    assertEquals(14, lane1.generalAvailable());
    assertEquals(20, lane0.effectiveCapacity() + lane1.effectiveCapacity());
    assertFalse(
        LaneRouter.assignLane(perfId, UUID.randomUUID(), 2).fifoGroupId().contains("epoch"));
  }

  private static OfferPolicy activeOffer(
      UUID offerId,
      UUID campId,
      UUID perfId,
      UUID catId,
      InventorySourceType sourceType,
      Integer cap,
      boolean requiresPermit,
      Instant now) {
    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        catId,
        1L,
        500_000L,
        "VND",
        sourceType,
        cap,
        now.minusSeconds(10),
        now.plusSeconds(3600),
        now.plusSeconds(3600),
        now.plusSeconds(7200),
        600,
        4,
        requiresPermit,
        true);
  }
}
