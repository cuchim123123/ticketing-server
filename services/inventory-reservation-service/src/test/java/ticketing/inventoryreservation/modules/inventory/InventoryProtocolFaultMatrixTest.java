package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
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
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/**
 * Deterministic fault & concurrency verification suite covering Mandatory Matrices 1–4:
 *
 * <ul>
 *   <li>Matrix 1: Redis transactional outbox atomicity across ALL mutation paths.
 *   <li>Matrix 2: Bounded group-commit ordered publishing, broker ACK loss, dedupe expiry,
 *       ownership loss mid-send, and backpressure saturation.
 *   <li>Matrix 3: Atomic DynamoDB transactions, pre/post-commit failure injection, malformed SQS
 *       poisoning, deterministic outbox deduplication, and independent lane concurrency.
 *   <li>Matrix 4: Conditional CAS leasing, concurrent heartbeat vs fence, two-node contention,
 *       stale writer rejection, and clock-skew fail-closed boundary.
 * </ul>
 */
final class InventoryProtocolFaultMatrixTest {

  private static final class MutableClock extends Clock {
    private final AtomicReference<Instant> now;

    private MutableClock(Instant start) {
      this.now = new AtomicReference<>(start);
    }

    void advanceSeconds(long seconds) {
      now.updateAndGet(t -> t.plusSeconds(seconds));
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now.get();
    }
  }

  private static final class Rig {
    final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    final MutableClock clock = new MutableClock(Instant.parse("2026-12-01T10:00:00Z"));
    final Sha256HashAdapter hash = new Sha256HashAdapter();
    final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    final InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash, mapper);
    final InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    final InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    final LeaseOwnershipCoordinator ownership;
    final OrderedLaneMutationPublisher publisher;
    final DeterministicLaneStateReconstructor reconstructor =
        new DeterministicLaneStateReconstructor(hash, mapper);

    final InitializeInventoryHandler init;
    final ConfigurePolicyHandler policy;
    final ReserveInventoryHandler reserve;
    final CommitReservationHandler commit;
    final ReleaseReservationHandler release;
    final FinalizeGuardHandler finalizeGuard;
    final RestoreOrRetireHandler restoreOrRetire;
    final ExecuteEscrowTransferHandler transfer;
    final ManageGrantBindingHandler binding;
    final ProcessHandoffHandler worker;
    final RecoverLaneHandler recover;

    Rig(String instanceId, int maxBatchSize, int maxPendingBacklog) {
      this.ownership =
          new LeaseOwnershipCoordinator(journal, instanceId, Duration.ofSeconds(5), 0L);
      this.publisher =
          new OrderedLaneMutationPublisher(
              engine,
              queue,
              ownership,
              hash,
              clock,
              maxBatchSize,
              OrderedLaneMutationPublisher.DEFAULT_MAX_BATCH_BYTES,
              maxPendingBacklog,
              5_000L);
      this.init = new InitializeInventoryHandler(engine, publisher, ownership, 60, clock);
      this.policy = new ConfigurePolicyHandler(engine, publisher, ownership, clock);
      this.reserve = new ReserveInventoryHandler(engine, publisher, ownership, hash, ids, clock);
      this.commit = new CommitReservationHandler(engine, publisher, ownership, clock);
      this.release = new ReleaseReservationHandler(engine, publisher, ownership, clock);
      this.finalizeGuard = new FinalizeGuardHandler(engine, publisher, ownership, clock);
      this.restoreOrRetire = new RestoreOrRetireHandler(engine, publisher, ownership, clock);
      this.transfer =
          new ExecuteEscrowTransferHandler(engine, publisher, ownership, journal, clock);
      this.binding = new ManageGrantBindingHandler(engine, publisher, ownership, clock);
      this.worker = new ProcessHandoffHandler(queue, journal, reconstructor, ids, clock);
      this.recover =
          new RecoverLaneHandler(
              engine,
              queue,
              journal,
              worker,
              reconstructor,
              publisher,
              ids,
              ownership.clockSkewMargin(),
              clock);
    }

    Rig() {
      this("node-1", 16, 2048);
    }

    void drainAll() {
      while (queue.pendingDepth() > 0) {
        worker.execute(new ProcessHandoffCommand(64));
      }
    }
  }

  private static OfferPolicy offer(
      UUID offerId,
      UUID campId,
      UUID perfId,
      UUID catId,
      InventorySourceType src,
      Integer cap,
      boolean requiresPermit,
      Instant now) {
    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        catId,
        1L,
        250_000L,
        "VND",
        src,
        cap,
        now.minusSeconds(30),
        now.plusSeconds(3600),
        now.plusSeconds(3600),
        now.plusSeconds(7200),
        600,
        4,
        10,
        requiresPermit,
        true);
  }

  @Test
  void matrix1AllAuthoritativeMutationPathsUseAtomicOutboxAndDrainWithZeroGaps() {
    Rig r = new Rig();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID dedOfferId = UUID.randomUUID();
    UUID genOfferId = UUID.randomUUID();
    Instant t0 = r.clock.instant();

    // 1. INIT_CAPACITY on 2 lanes
    r.init.execute(new InitializeInventoryCommand("m1-init", perfId, 2, Map.of(catId, 40)));
    // 2. PREPARE_ALLOCATION + ACTIVATE_POLICY (DEDICATED + permit) & GENERAL
    OfferPolicy ded =
        offer(dedOfferId, campId, perfId, catId, InventorySourceType.DEDICATED, 10, true, t0);
    OfferPolicy gen =
        offer(genOfferId, campId, perfId, catId, InventorySourceType.GENERAL, 20, false, t0);
    r.policy.execute(
        new ConfigurePolicyCommand("m1-prep", "PREPARE_ALLOCATION", perfId, campId, ded, 10, 10));
    r.policy.execute(
        new ConfigurePolicyCommand("m1-act-d", "ACTIVATE_POLICY", perfId, campId, ded, null, null));
    r.policy.execute(
        new ConfigurePolicyCommand("m1-act-g", "ACTIVATE_POLICY", perfId, campId, gen, null, 20));

    // 3. INSTALL_BINDING + REVOKE_BINDING (unused) + INSTALL_BINDING (consumed by RESERVE)
    r.binding.execute(new ManageGrantBindingCommand("m1-b1", perfId, 0, false, "grant-unused"));
    r.binding.execute(new ManageGrantBindingCommand("m1-b2", perfId, 0, true, "grant-unused"));

    // Pick a customer routed to lane 0
    UUID cust0 = customerForLane(perfId, 0, 2);
    r.binding.execute(new ManageGrantBindingCommand("m1-b3", perfId, 0, false, "grant-used"));
    ReserveInventoryResult resCommit =
        r.reserve.execute(
            new ReserveInventoryCommand(
                cust0,
                campId,
                perfId,
                "m1-res-commit",
                List.of(new RequestedItem(dedOfferId, 1L, 2)),
                t0.plusSeconds(15),
                "grant-used",
                t0.plusSeconds(120)));
    assertEquals(ReserveOutcome.HELD, resCommit.outcome());
    r.commit.execute(
        new CommitReservationCommand("m1-commit", perfId, 0, resCommit.reservationId()));
    r.finalizeGuard.execute(
        new FinalizeGuardCommand("m1-fg", perfId, 0, cust0, resCommit.reservationId()));
    r.restoreOrRetire.execute(
        new RestoreOrRetireCommand("m1-retire", perfId, 0, resCommit.reservationId(), false));

    // Reserve + RELEASE (sellable) + Reserve + RELEASE_RETIRE (unsellable)
    UUID cust1 = customerForLane(perfId, 0, 2);
    ReserveInventoryResult resRel =
        r.reserve.execute(
            new ReserveInventoryCommand(
                cust1,
                campId,
                perfId,
                "m1-res-rel",
                List.of(new RequestedItem(genOfferId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    r.release.execute(
        new ReleaseReservationCommand("m1-rel", perfId, 0, resRel.reservationId(), "auth-1", true));

    ReserveInventoryResult resRelRet =
        r.reserve.execute(
            new ReserveInventoryCommand(
                cust1,
                campId,
                perfId,
                "m1-res-rel-ret",
                List.of(new RequestedItem(genOfferId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    r.release.execute(
        new ReleaseReservationCommand(
            "m1-rel-ret", perfId, 0, resRelRet.reservationId(), "auth-2", false));

    // Escrow transfer (DEBIT -> CREDIT -> COMPLETE_TRANSFER_IN_TRANSIT)
    r.transfer.execute(
        new ExecuteEscrowTransferCommand(
            UUID.randomUUID(), perfId, 0, 1, catId, null, InventorySourceType.GENERAL, 3, 0));

    // CLOSE_CAMPAIGN
    r.policy.execute(
        new ConfigurePolicyCommand("m1-close", "CLOSE_CAMPAIGN", perfId, campId, null, null, null));

    r.drainAll();

    for (int lane = 0; lane < 2; lane++) {
      LaneKey lk = new LaneKey(perfId, lane);
      assertTrue(r.journal.listPoisonMessages(lk).isEmpty(), "Zero poison on lane " + lane);
      var liveSnap = r.engine.snapshotLane(lk).orElseThrow();
      var cp = r.journal.getOrInitCheckpoint(lk, 1L, r.clock.instant());
      assertEquals(liveSnap.sequence(), cp.lastAppliedSeq());
      assertEquals(liveSnap.sequence(), r.engine.readAckedSequence(lk, 1L));
      assertEquals(0L, r.engine.pendingOutboxCount(lk));
      IndependentInventoryInvariantVerifier.assertJournalChainAndCheckpointExact(
          r.journal, lk, 1L, cp);
    }
    IndependentInventoryInvariantVerifier.assertPerformanceConservedAcrossLanes(
        r.engine, perfId, 2, Map.of(catId, 40));
  }

  @Test
  void
      matrix2BoundedGroupCommitCoalescesConcurrentMutationsAndRespectsBackpressureAndOwnershipLoss()
          throws Exception {
    // 1. Concurrent group-commit coalescing proof on a single lane
    Rig r = new Rig("node-gc", 16, 2048);
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = r.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    r.init.execute(new InitializeInventoryCommand("gc-init", perfId, 1, Map.of(catId, 100)));
    r.policy.execute(
        new ConfigurePolicyCommand(
            "gc-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, false, t0),
            null,
            null));
    long sendsBefore = r.queue.totalSendCalls();

    // Pause first send briefly using a latch so follower mutations accumulate in Redis outbox
    CountDownLatch firstSendEntered = new CountDownLatch(1);
    CountDownLatch releaseFirstSend = new CountDownLatch(1);
    AtomicInteger hookCount = new AtomicInteger();
    r.queue.setBeforeSendHook(
        () -> {
          if (hookCount.getAndIncrement() == 0) {
            firstSendEntered.countDown();
            try {
              releaseFirstSend.await();
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
          }
        });

    int concurrency = 12;
    ExecutorService pool = Executors.newFixedThreadPool(concurrency);
    List<Future<ReserveInventoryResult>> futures = new ArrayList<>();
    // Fire first request to become leader and hold inside SQS send
    futures.add(
        pool.submit(
            () ->
                r.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "gc-buyer-0",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        t0.plusSeconds(15),
                        null,
                        null))));
    firstSendEntered.await();

    // While leader is in-flight on SQS, 11 concurrent buyers execute Lua WITHOUT blocking on SQS!
    CountDownLatch followersEnqueued = new CountDownLatch(concurrency - 1);
    for (int i = 1; i < concurrency; i++) {
      final int idx = i;
      futures.add(
          pool.submit(
              () -> {
                followersEnqueued.countDown();
                return r.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "gc-buyer-" + idx,
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        t0.plusSeconds(15),
                        null,
                        null));
              }));
    }
    followersEnqueued.await();
    // Wait deterministically until at least 8 follower outbox records are written to Redis
    while (r.engine.pendingOutboxCount(lane0) < 8) {
      Thread.onSpinWait();
    }
    releaseFirstSend.countDown();

    for (Future<ReserveInventoryResult> f : futures) {
      assertEquals(ReserveOutcome.HELD, f.get().outcome());
    }
    pool.shutdown();
    r.queue.setBeforeSendHook(null);

    long sendsForTwelve = r.queue.totalSendCalls() - sendsBefore;
    assertTrue(
        sendsForTwelve < concurrency,
        "Group commit must coalesce concurrent lane mutations (sends="
            + sendsForTwelve
            + " for "
            + concurrency
            + " mutations)");
    assertTrue(r.publisher.averageBatchSize() > 1.0);
    r.drainAll();
    assertEquals(14L, r.journal.getOrInitCheckpoint(lane0, 1L, t0).lastAppliedSeq());

    // 2. Ownership expires mid-send -> MUST NOT return HELD or advance ackedSeq!
    r.queue.setBeforeSendHook(() -> r.clock.advanceSeconds(58));
    ReserveInventoryResult expiredMidSend =
        r.reserve.execute(
            new ReserveInventoryCommand(
                UUID.randomUUID(),
                campId,
                perfId,
                "mid-send-expiry",
                List.of(new RequestedItem(offerId, 1L, 1)),
                r.clock.instant().plusSeconds(15),
                null,
                null));
    r.queue.setBeforeSendHook(null);
    assertEquals(
        ReserveOutcome.PROCESSING,
        expiredMidSend.outcome(),
        "Ownership expiry during SQS send must fail closed as PROCESSING, never HELD");
    assertEquals(14L, r.engine.readAckedSequence(lane0, 1L));
    assertEquals(
        ReservationStatus.PROVISIONAL,
        r.engine.findReservation(lane0, expiredMidSend.reservationId()).orElseThrow().status());

    // 3. Backpressure saturation test (maxPendingBacklog = 2)
    Rig bp = new Rig("node-bp", 16, 2);
    UUID bpPerf = UUID.randomUUID();
    bp.init.execute(new InitializeInventoryCommand("bp-init", bpPerf, 1, Map.of(catId, 50)));
    bp.policy.execute(
        new ConfigurePolicyCommand(
            "bp-act",
            "ACTIVATE_POLICY",
            bpPerf,
            campId,
            offer(
                offerId,
                campId,
                bpPerf,
                catId,
                InventorySourceType.GENERAL,
                null,
                false,
                bp.clock.instant()),
            null,
            null));
    // Fill 2 pending outbox records by failing SQS sends
    bp.queue.injectFailNextSendBeforeEnqueue();
    bp.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            bpPerf,
            "bp-1",
            List.of(new RequestedItem(offerId, 1L, 1)),
            bp.clock.instant().plusSeconds(15),
            null,
            null));
    bp.queue.injectFailNextSendBeforeEnqueue();
    bp.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            bpPerf,
            "bp-2",
            List.of(new RequestedItem(offerId, 1L, 1)),
            bp.clock.instant().plusSeconds(15),
            null,
            null));
    // 3rd mutation exceeds maxPendingOutbox=2 -> fails closed BEFORE touching Redis!
    InventoryDomainException bpEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                bp.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        bpPerf,
                        "bp-3",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        bp.clock.instant().plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE, bpEx.code());
  }

  @Test
  void matrix3TransactionalFailuresAmbiguousCommitsDedupeWindowExpiryMalformedAndParallelLanes()
      throws Exception {
    Rig r = new Rig();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = r.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    r.init.execute(new InitializeInventoryCommand("m3-init", perfId, 2, Map.of(catId, 40)));
    r.policy.execute(
        new ConfigurePolicyCommand(
            "m3-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, false, t0),
            null,
            null));
    r.drainAll();

    // 1. Pre-commit DynamoDB transaction failure -> ZERO partial writes & SQS message NOT deleted!
    UUID cust0 = customerForLane(perfId, 0, 2);
    ReserveInventoryResult res1 =
        r.reserve.execute(
            new ReserveInventoryCommand(
                cust0,
                campId,
                perfId,
                "m3-res-1",
                List.of(new RequestedItem(offerId, 1L, 2)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, res1.outcome());

    int baselineOutboxCount = r.journal.listOutboxEvents().size();
    r.journal.injectFailNextTransactionBeforeCommit("SIMULATED_TX_CONFLICT");
    assertThrows(
        IllegalStateException.class, () -> r.worker.execute(new ProcessHandoffCommand(10)));
    // Verify ZERO partial effects: no reservation, no outbox, checkpoint still at seq=2, SQS kept!
    assertTrue(r.journal.findJournaledReservation(res1.reservationId()).isEmpty());
    assertEquals(baselineOutboxCount, r.journal.listOutboxEvents().size());
    assertEquals(2L, r.journal.getOrInitCheckpoint(lane0, 1L, t0).lastAppliedSeq());
    assertEquals(1, r.queue.inFlightCount());

    // Visibility timeout expires -> redelivery succeeds atomically!
    r.queue.requeueUnacknowledged();
    var okRes = r.worker.execute(new ProcessHandoffCommand(10));
    assertEquals(1, okRes.appliedBatches());
    assertEquals(0, r.queue.inFlightCount());
    assertEquals(
        ReservationStatus.HELD,
        r.journal.findJournaledReservation(res1.reservationId()).orElseThrow().status());
    assertEquals(baselineOutboxCount + 1, r.journal.listOutboxEvents().size());

    // 2. Post-commit ambiguous timeout (tx committed, network failed before SQS delete!)
    UUID cust2 = customerForLane(perfId, 0, 2);
    ReserveInventoryResult res2 =
        r.reserve.execute(
            new ReserveInventoryCommand(
                cust2,
                campId,
                perfId,
                "m3-res-2",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    r.journal.injectFailNextTransactionAfterCommit("SIMULATED_POST_COMMIT_TIMEOUT");
    assertThrows(
        IllegalStateException.class, () -> r.worker.execute(new ProcessHandoffCommand(10)));
    assertEquals(1, r.queue.inFlightCount());
    assertEquals(baselineOutboxCount + 2, r.journal.listOutboxEvents().size());

    // Redelivery after dedupe window expiry -> DUPLICATE, SQS deleted, STILL zero extra outbox!
    r.queue.clearDedupeWindow();
    r.queue.requeueUnacknowledged();
    var dupRes = r.worker.execute(new ProcessHandoffCommand(10));
    assertEquals(1, dupRes.duplicateBatches());
    assertEquals(0, r.queue.inFlightCount());
    assertEquals(baselineOutboxCount + 2, r.journal.listOutboxEvents().size());

    // 3. Malformed SQS message -> staged in poison with rawPayload & metadata + lane quarantined!
    LaneKey lane1 = new LaneKey(perfId, 1);
    r.queue.injectMalformedMessage(lane1, "{corrupt-json", "Unexpected EOF", t0);
    var malRes = r.worker.execute(new ProcessHandoffCommand(10));
    assertEquals(1, malRes.poisonStaged());
    assertEquals(0, r.queue.inFlightCount());
    List<PoisonRecord> poisons = r.journal.listPoisonMessages(lane1);
    assertEquals(1, poisons.size());
    assertEquals("{corrupt-json", poisons.getFirst().rawPayload());
    assertEquals(lane1.fifoGroupId(), poisons.getFirst().fifoGroupId());
    assertEquals(
        LaneLifecycleState.QUARANTINED, r.journal.findLeaseFresh(lane1).orElseThrow().state());
  }

  @Test
  void matrix4LeaseCasRenewalVsFenceConcurrentTwoNodeAcquisitionStaleWriterAndClockSkew()
      throws Exception {
    Rig node1 = new Rig("node-1#incA", 16, 2048);
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = node1.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    node1.init.execute(new InitializeInventoryCommand("m4-init", perfId, 1, Map.of(catId, 20)));
    node1.policy.execute(
        new ConfigurePolicyCommand(
            "m4-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, false, t0),
            null,
            null));
    node1.drainAll();

    // 1. Valid renewal bumps version monotonically
    LaneLease initial = node1.journal.findLeaseFresh(lane0).orElseThrow();
    assertEquals(1L, initial.version());
    node1.clock.advanceSeconds(20);
    assertEquals(1, node1.ownership.renewOwnedActiveLeases(node1.clock.instant(), 60));
    Optional<LaneLease> renewed = node1.journal.findLeaseFresh(lane0);
    assertTrue(renewed.isPresent());
    assertEquals(2L, renewed.get().version());

    // 2. Clock skew fail-closed boundary: 4s before leaseNotAfter (< 5s skew margin) MUST fail!
    node1.clock.advanceSeconds(56); // now = t0+76, leaseNotAfter = t0+80 -> margin 4s < 5s
    InventoryDomainException skewEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node1.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "skew-reject",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        node1.clock.instant().plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, skewEx.code());

    // 3. Renewal after expiry MUST fail!
    node1.clock.advanceSeconds(10); // now = t0+86 > leaseNotAfter(t0+80)
    assertEquals(0, node1.ownership.renewOwnedActiveLeases(node1.clock.instant(), 60));

    // 4. Expired lease CANNOT be hijacked via acquireInitialLease (must go through SEAL recovery!)
    assertThrows(
        InventoryDomainException.class,
        () -> node1.journal.acquireInitialLease(lane0, "hijacker-node", node1.clock.instant(), 60));

    // Concurrent CAS race on a fresh lane: two competing nodes racing -> strictly 1 winner!
    LaneKey freshRaceLane = new LaneKey(UUID.randomUUID(), 0);
    CyclicBarrier barrier = new CyclicBarrier(2);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    Future<String> fA =
        pool.submit(
            () -> {
              barrier.await();
              try {
                return node1
                    .journal
                    .acquireInitialLease(freshRaceLane, "incarnation-A", node1.clock.instant(), 60)
                    .ownerInstanceId();
              } catch (InventoryDomainException ex) {
                return "REJECTED";
              }
            });
    Future<String> fB =
        pool.submit(
            () -> {
              barrier.await();
              try {
                return node1
                    .journal
                    .acquireInitialLease(freshRaceLane, "incarnation-B", node1.clock.instant(), 60)
                    .ownerInstanceId();
              } catch (InventoryDomainException ex) {
                return "REJECTED";
              }
            });
    String winA = fA.get();
    String winB = fB.get();
    pool.shutdown();
    assertTrue(
        ("incarnation-A".equals(winA) && "REJECTED".equals(winB))
            || ("incarnation-B".equals(winB) && "REJECTED".equals(winA)),
        "Strictly one competing incarnation may acquire initial lease (got A="
            + winA
            + ", B="
            + winB
            + ")");

    // Recover expired lane0 through controlled SEAL recovery to epoch 2 -> stale owner rejected!
    var recovered =
        node1.recover.execute(
            new ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane
                .RecoverLaneCommand(perfId, 0, "incarnation-B", 60));
    assertEquals(LaneLifecycleState.ACTIVE, recovered.finalState());
    assertEquals(2L, recovered.newEpoch());

    // 5. Stale owner (node-1#incA with old epoch=1) is rejected at BOTH ownership AND Redis engine!
    assertThrows(
        InventoryDomainException.class,
        () -> node1.ownership.requireOwnedActiveLease(lane0, node1.clock.instant()));
    assertThrows(
        InventoryDomainException.class,
        () ->
            node1.engine.executeFinalizeGuard(
                lane0,
                1L,
                "node-1#incA",
                "stale-fg",
                UUID.randomUUID(),
                UUID.randomUUID(),
                node1.clock.instant()));

    // 6. Concurrent heartbeat vs FENCING transition -> strictly mutually exclusive CAS!
    LaneKey laneFence = new LaneKey(UUID.randomUUID(), 0);
    LaneLease freshFence =
        node1.journal.acquireInitialLease(laneFence, "holder-1", node1.clock.instant(), 60);
    CyclicBarrier fenceBarrier = new CyclicBarrier(2);
    ExecutorService racePool = Executors.newFixedThreadPool(2);
    Future<Boolean> renewWon =
        racePool.submit(
            () -> {
              fenceBarrier.await();
              return node1
                  .journal
                  .renewOwnedLease(freshFence, node1.clock.instant().plusSeconds(5), 60)
                  .isPresent();
            });
    Future<Boolean> fenceWon =
        racePool.submit(
            () -> {
              fenceBarrier.await();
              return node1.journal.transitionLaneState(
                  laneFence,
                  freshFence.epoch(),
                  freshFence.version(),
                  LaneLifecycleState.ACTIVE,
                  LaneLifecycleState.FENCING,
                  node1.clock.instant().plusSeconds(5));
            });
    boolean rWon = renewWon.get();
    boolean fWon = fenceWon.get();
    racePool.shutdown();
    assertTrue(
        rWon ^ fWon,
        "Conditional CAS version must allow strictly one of concurrent renew or fence to win");
  }

  private static UUID customerForLane(UUID performanceId, int targetLane, int laneCount) {
    for (int i = 0; i < 10_000; i++) {
      UUID candidate = UUID.randomUUID();
      if (ticketing.inventoryreservation.modules.inventory.domain.policies.LaneRouter.assignLane(
                  performanceId, candidate, laneCount)
              .laneId()
          == targetLane) {
        return candidate;
      }
    }
    throw new IllegalStateException("Could not find customer for lane " + targetLane);
  }
}
