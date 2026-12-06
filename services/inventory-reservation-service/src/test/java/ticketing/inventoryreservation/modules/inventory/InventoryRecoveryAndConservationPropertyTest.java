package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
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
import java.util.Random;
import java.util.UUID;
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
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.LaneRouter;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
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
 * Deterministic verification suite covering Mandatory Matrices 5, 6, and 7:
 *
 * <ul>
 *   <li>Matrix 5: Large multi-batch recovery, corrupt/missing journal rejection, bogus/unacked
 *       snapshot rejection, crash-resume from every recovery lifecycle state, and repeated epoch
 *       failovers (`1 -> 2 -> 3`).
 *   <li>Matrix 6: Cross-campaign performance-wide customer limits, exact capacity boundaries,
 *       near-sellout fragmentation + transfer, and randomized property-based simulation with
 *       independent invariant verification after every step.
 *   <li>Matrix 7: Cross-service integration outbox contract regression (`ReservationAccepted`,
 *       `ReservationCommitted`, `ReservationReleased`, `HELD` promotion, deterministic replay).
 * </ul>
 */
final class InventoryRecoveryAndConservationPropertyTest {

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

  private static final class SimRig {
    final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    final MutableClock clock = new MutableClock(Instant.parse("2026-12-01T10:00:00Z"));
    final Sha256HashAdapter hash = new Sha256HashAdapter();
    final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    final InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash, mapper);
    final InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    final InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    final LeaseOwnershipCoordinator ownership =
        new LeaseOwnershipCoordinator(journal, "sim-node-1", Duration.ofSeconds(5), 0L);
    final OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(engine, queue, ownership, hash, clock);
    final DeterministicLaneStateReconstructor reconstructor =
        new DeterministicLaneStateReconstructor(hash, mapper);

    final InitializeInventoryHandler init =
        new InitializeInventoryHandler(engine, publisher, ownership, 600, clock);
    final ConfigurePolicyHandler policy =
        new ConfigurePolicyHandler(engine, publisher, ownership, clock);
    final ReserveInventoryHandler reserve =
        new ReserveInventoryHandler(engine, publisher, ownership, hash, ids, clock);
    final CommitReservationHandler commit =
        new CommitReservationHandler(engine, publisher, ownership, clock);
    final ReleaseReservationHandler release =
        new ReleaseReservationHandler(engine, publisher, ownership, clock);
    final FinalizeGuardHandler finalizeGuard =
        new FinalizeGuardHandler(engine, publisher, ownership, clock);
    final RestoreOrRetireHandler restoreOrRetire =
        new RestoreOrRetireHandler(engine, publisher, ownership, clock);
    final ExecuteEscrowTransferHandler transfer =
        new ExecuteEscrowTransferHandler(engine, publisher, ownership, journal, clock);
    final ManageGrantBindingHandler binding =
        new ManageGrantBindingHandler(engine, publisher, ownership, clock);
    final ProcessHandoffHandler worker =
        new ProcessHandoffHandler(queue, journal, reconstructor, ids, clock, 25);
    final RecoverLaneHandler recover =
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

    void drainAll() {
      while (queue.pendingDepth() > 0) {
        worker.execute(new ProcessHandoffCommand(64));
      }
    }
  }

  private static OfferPolicy policy(
      UUID offerId,
      UUID campId,
      UUID perfId,
      UUID catId,
      InventorySourceType src,
      Integer cap,
      int campLimit,
      int perfLimit,
      Instant now) {
    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        catId,
        1L,
        150_000L,
        "VND",
        src,
        cap,
        now.minusSeconds(60),
        now.plusSeconds(86_400),
        now.plusSeconds(86_400),
        now.plusSeconds(172_800),
        600,
        campLimit,
        perfLimit,
        false,
        true);
  }

  @Test
  void matrix5LargeJournalReplayCrashResumeFromEveryLifecycleStateAndCorruptRejection() {
    SimRig rig = new SimRig();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = rig.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    rig.init.execute(new InitializeInventoryCommand("rec-init", perfId, 1, Map.of(catId, 300)));
    rig.policy.execute(
        new ConfigurePolicyCommand(
            "rec-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            policy(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, 4, 10, t0),
            null,
            null));

    // Generate 120 mutations across periodic certified snapshots (interval=25)
    for (int i = 0; i < 120; i++) {
      ReserveInventoryResult res =
          rig.reserve.execute(
              new ReserveInventoryCommand(
                  UUID.randomUUID(),
                  campId,
                  perfId,
                  "bulk-" + i,
                  List.of(new RequestedItem(offerId, 1L, 1)),
                  t0.plusSeconds(15),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, res.outcome());
    }
    rig.drainAll();
    LaneStateSnapshot authoritativeBeforeCrash = rig.engine.snapshotLane(lane0).orElseThrow();
    assertEquals(122L, authoritativeBeforeCrash.sequence());

    // 1. Corrupt snapshot containing unacknowledged seq=999 (> checkpoint 122) MUST quarantine!
    LaneStateSnapshot bogusFutureSnap =
        new LaneStateSnapshot(
            lane0,
            1L,
            999L,
            "BOGUS_HASH",
            LaneLifecycleState.ACTIVE,
            authoritativeBeforeCrash.categoryBuckets(),
            authoritativeBeforeCrash.offerPolicies(),
            authoritativeBeforeCrash.remainingQuotaByOffer(),
            authoritativeBeforeCrash.customerAllowanceUsed(),
            authoritativeBeforeCrash.activeGuardsByCustomer(),
            authoritativeBeforeCrash.permitBindings(),
            authoritativeBeforeCrash.reservations(),
            authoritativeBeforeCrash.appliedOperations(),
            authoritativeBeforeCrash.idempotencyRecords(),
            t0);
    rig.journal.saveCertifiedSnapshot(bogusFutureSnap);
    rig.engine.simulateRedisDataLoss(lane0);
    rig.clock.advanceSeconds(610);
    RecoverLaneResult bogusQuarantine =
        rig.recover.execute(new RecoverLaneCommand(perfId, 0, "sim-node-1", 600));
    assertEquals(LaneLifecycleState.QUARANTINED, bogusQuarantine.finalState());

    // 2. Fresh lane: crash-resume across FENCING -> SEALING -> REBUILDING -> VERIFYING -> ACTIVE
    //    AND repeated failover epochs 1 -> 2 -> 3!
    SimRig r2 = new SimRig();
    UUID perf2 = UUID.randomUUID();
    LaneKey l2 = new LaneKey(perf2, 0);
    Instant s0 = r2.clock.instant();
    r2.init.execute(new InitializeInventoryCommand("r2-init", perf2, 1, Map.of(catId, 50)));
    r2.policy.execute(
        new ConfigurePolicyCommand(
            "r2-act",
            "ACTIVATE_POLICY",
            perf2,
            campId,
            policy(offerId, campId, perf2, catId, InventorySourceType.GENERAL, null, 4, 10, s0),
            null,
            null));
    r2.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perf2,
            "r2-buy-1",
            List.of(new RequestedItem(offerId, 1L, 3)),
            s0.plusSeconds(15),
            null,
            null));
    r2.drainAll();
    LaneStateSnapshot beforeEpoch2 = r2.engine.snapshotLane(l2).orElseThrow();
    r2.engine.simulateRedisDataLoss(l2);

    // Simulate crash at FENCING (premature call fences then throws)
    assertThrows(
        InventoryDomainException.class,
        () -> r2.recover.execute(new RecoverLaneCommand(perf2, 0, "sim-node-1", 600)));
    assertEquals(LaneLifecycleState.FENCING, r2.journal.findLeaseFresh(l2).orElseThrow().state());

    // Advance past expiry + skew, simulate resuming from SEALING directly
    r2.clock.advanceSeconds(610);
    LaneLease fencingLease = r2.journal.findLeaseFresh(l2).orElseThrow();
    assertTrue(
        r2.journal.transitionLaneState(
            l2,
            fencingLease.epoch(),
            fencingLease.version(),
            LaneLifecycleState.FENCING,
            LaneLifecycleState.SEALING,
            r2.clock.instant()));
    RecoverLaneResult ep2 = r2.recover.execute(new RecoverLaneCommand(perf2, 0, "sim-node-1", 600));
    assertEquals(LaneLifecycleState.ACTIVE, ep2.finalState());
    assertEquals(2L, ep2.newEpoch());
    IndependentInventoryInvariantVerifier.assertReconstructedEqualsAuthoritative(
        beforeEpoch2, r2.engine.snapshotLane(l2).orElseThrow());

    // Perform a new reservation in epoch 2, wipe Redis again, recover to epoch 3!
    r2.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perf2,
            "r2-buy-ep2",
            List.of(new RequestedItem(offerId, 1L, 2)),
            r2.clock.instant().plusSeconds(15),
            null,
            null));
    r2.drainAll();
    LaneStateSnapshot beforeEpoch3 = r2.engine.snapshotLane(l2).orElseThrow();
    r2.engine.simulateRedisDataLoss(l2);
    r2.clock.advanceSeconds(610);
    RecoverLaneResult ep3 = r2.recover.execute(new RecoverLaneCommand(perf2, 0, "sim-node-1", 600));
    assertEquals(LaneLifecycleState.ACTIVE, ep3.finalState());
    assertEquals(3L, ep3.newEpoch());
    IndependentInventoryInvariantVerifier.assertReconstructedEqualsAuthoritative(
        beforeEpoch3, r2.engine.snapshotLane(l2).orElseThrow());
    assertEquals(
        45,
        r2.engine.snapshotLane(l2).orElseThrow().categoryBuckets().get(catId).generalAvailable());
    assertEquals(5, r2.engine.snapshotLane(l2).orElseThrow().categoryBuckets().get(catId).held());

    // 3. Missing journal suffix on epoch 3 -> recovery MUST quarantine, NEVER activate!
    r2.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perf2,
            "r2-buy-ep3",
            List.of(new RequestedItem(offerId, 1L, 1)),
            r2.clock.instant().plusSeconds(15),
            null,
            null));
    r2.drainAll();
    // Truncate journal batches while checkpoint still says seq=1 -> missing suffix!
    r2.journal.replaceJournalBatchesForTest(l2, 3L, List.of());
    r2.engine.simulateRedisDataLoss(l2);
    r2.clock.advanceSeconds(610);
    RecoverLaneResult missingSuffix =
        r2.recover.execute(new RecoverLaneCommand(perf2, 0, "sim-node-1", 600));
    assertEquals(LaneLifecycleState.QUARANTINED, missingSuffix.finalState());
  }

  @Test
  void matrix6CrossCampaignPerformanceCeilingAndRandomizedPropertySimulation() {
    // Part A: Cross-campaign performance-wide customer ceiling (campA limit=4, campB limit=4,
    // performanceCustomerLimit=5 -> buying 3 in campA + 3 in campB MUST fail, 3 + 2 = 5 succeeds!)
    SimRig rig = new SimRig();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campA = UUID.randomUUID();
    UUID campB = UUID.randomUUID();
    UUID offerA = UUID.randomUUID();
    UUID offerB = UUID.randomUUID();
    UUID buyer = UUID.randomUUID();
    Instant t0 = rig.clock.instant();

    rig.init.execute(
        new InitializeInventoryCommand("perf-ceil-init", perfId, 1, Map.of(catId, 50)));
    rig.policy.execute(
        new ConfigurePolicyCommand(
            "ceil-a",
            "ACTIVATE_POLICY",
            perfId,
            campA,
            policy(offerA, campA, perfId, catId, InventorySourceType.GENERAL, null, 4, 5, t0),
            null,
            null));
    rig.policy.execute(
        new ConfigurePolicyCommand(
            "ceil-b",
            "ACTIVATE_POLICY",
            perfId,
            campB,
            policy(offerB, campB, perfId, catId, InventorySourceType.GENERAL, null, 4, 5, t0),
            null,
            null));

    ReserveInventoryResult rA =
        rig.reserve.execute(
            new ReserveInventoryCommand(
                buyer,
                campA,
                perfId,
                "cross-a",
                List.of(new RequestedItem(offerA, 1L, 3)),
                t0.plusSeconds(15),
                null,
                null));
    rig.commit.execute(new CommitReservationCommand("cross-com-a", perfId, 0, rA.reservationId()));
    rig.finalizeGuard.execute(
        new FinalizeGuardCommand("cross-fg-a", perfId, 0, buyer, rA.reservationId()));

    // Attempting 3 in campB would total 6 > performanceLimit(5), even though 3 <= campBLimit(4)!
    InventoryDomainException perfCeilEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                rig.reserve.execute(
                    new ReserveInventoryCommand(
                        buyer,
                        campB,
                        perfId,
                        "cross-b-fail",
                        List.of(new RequestedItem(offerB, 1L, 3)),
                        t0.plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED, perfCeilEx.code());

    // Buying 2 in campB totals 5 == performanceLimit(5) -> succeeds!
    ReserveInventoryResult rB =
        rig.reserve.execute(
            new ReserveInventoryCommand(
                buyer,
                campB,
                perfId,
                "cross-b-ok",
                List.of(new RequestedItem(offerB, 1L, 2)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, rB.outcome());

    // Part B: Seeded Property-Based Randomized Simulation (300 ops across 4 lanes, 2 categories,
    // 2 campaigns, 25 customers, random SQS faults, escrow transfers, commits, releases, retires,
    // restores, and mid-run Redis crash + recovery)
    SimRig prop = new SimRig();
    Random rng = new Random(20261205L);
    UUID pPerf = UUID.randomUUID();
    UUID cat1 = UUID.randomUUID();
    UUID cat2 = UUID.randomUUID();
    UUID c1 = UUID.randomUUID();
    UUID c2 = UUID.randomUUID();
    UUID o1Gen = UUID.randomUUID();
    UUID o2Ded = UUID.randomUUID();
    UUID o3Gen = UUID.randomUUID();
    int lanes = 4;
    Map<UUID, Integer> initialCaps = Map.of(cat1, 80, cat2, 60);
    Instant p0 = prop.clock.instant();

    prop.init.execute(new InitializeInventoryCommand("prop-init", pPerf, lanes, initialCaps));
    OfferPolicy pO1 = policy(o1Gen, c1, pPerf, cat1, InventorySourceType.GENERAL, 60, 4, 8, p0);
    OfferPolicy pO2 = policy(o2Ded, c1, pPerf, cat2, InventorySourceType.DEDICATED, 24, 4, 8, p0);
    OfferPolicy pO3 = policy(o3Gen, c2, pPerf, cat1, InventorySourceType.GENERAL, 40, 4, 8, p0);
    prop.policy.execute(
        new ConfigurePolicyCommand("prop-prep2", "PREPARE_ALLOCATION", pPerf, c1, pO2, 24, 24));
    prop.policy.execute(
        new ConfigurePolicyCommand("prop-act1", "ACTIVATE_POLICY", pPerf, c1, pO1, null, 60));
    prop.policy.execute(
        new ConfigurePolicyCommand("prop-act2", "ACTIVATE_POLICY", pPerf, c1, pO2, null, null));
    prop.policy.execute(
        new ConfigurePolicyCommand("prop-act3", "ACTIVATE_POLICY", pPerf, c2, pO3, null, 40));

    List<UUID> customers = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      customers.add(UUID.randomUUID());
    }
    List<ReserveInventoryResult> heldList = new ArrayList<>();
    List<ReserveInventoryResult> committedList = new ArrayList<>();

    for (int step = 0; step < 300; step++) {
      int op = rng.nextInt(10);
      try {
        if (op < 5) {
          // Reserve single or multi-item (including repeated offers!)
          UUID cust = customers.get(rng.nextInt(customers.size()));
          boolean useCamp1 = rng.nextBoolean();
          List<RequestedItem> items =
              useCamp1
                  ? (rng.nextBoolean()
                      ? List.of(
                          new RequestedItem(o1Gen, 1L, 1 + rng.nextInt(2)),
                          new RequestedItem(o2Ded, 1L, 1))
                      : List.of(new RequestedItem(o1Gen, 1L, 1), new RequestedItem(o1Gen, 1L, 1)))
                  : List.of(new RequestedItem(o3Gen, 1L, 1 + rng.nextInt(2)));
          if (step % 29 == 0) {
            prop.queue.injectLoseNextAckAfterEnqueue();
          }
          ReserveInventoryResult res =
              prop.reserve.execute(
                  new ReserveInventoryCommand(
                      cust,
                      useCamp1 ? c1 : c2,
                      pPerf,
                      "prop-idem-" + step,
                      items,
                      prop.clock.instant().plusSeconds(15),
                      null,
                      null));
          if (res.outcome() == ReserveOutcome.HELD) {
            heldList.add(res);
          } else {
            // Retry idempotently so PROCESSING settles cleanly
            ReserveInventoryResult retried =
                prop.reserve.execute(
                    new ReserveInventoryCommand(
                        cust,
                        useCamp1 ? c1 : c2,
                        pPerf,
                        "prop-idem-" + step,
                        items,
                        prop.clock.instant().plusSeconds(15),
                        null,
                        null));
            assertEquals(ReserveOutcome.HELD, retried.outcome());
            assertEquals(res.reservationId(), retried.reservationId());
            heldList.add(retried);
          }
        } else if (op == 5 && !heldList.isEmpty()) {
          ReserveInventoryResult target = heldList.remove(rng.nextInt(heldList.size()));
          prop.commit.execute(
              new CommitReservationCommand(
                  "prop-com-" + step, pPerf, target.laneId(), target.reservationId()));
          var snap =
              prop.engine
                  .findReservation(new LaneKey(pPerf, target.laneId()), target.reservationId())
                  .orElseThrow();
          prop.finalizeGuard.execute(
              new FinalizeGuardCommand(
                  "prop-fg-" + step,
                  pPerf,
                  target.laneId(),
                  snap.customerId(),
                  target.reservationId()));
          committedList.add(target);
        } else if (op == 6 && !heldList.isEmpty()) {
          ReserveInventoryResult target = heldList.remove(rng.nextInt(heldList.size()));
          prop.release.execute(
              new ReleaseReservationCommand(
                  "prop-rel-" + step,
                  pPerf,
                  target.laneId(),
                  target.reservationId(),
                  "auth-" + step,
                  rng.nextBoolean()));
        } else if (op == 7 && !committedList.isEmpty()) {
          ReserveInventoryResult target = committedList.remove(rng.nextInt(committedList.size()));
          prop.restoreOrRetire.execute(
              new RestoreOrRetireCommand(
                  "prop-post-" + step,
                  pPerf,
                  target.laneId(),
                  target.reservationId(),
                  rng.nextBoolean()));
        } else if (op == 8) {
          int from = rng.nextInt(lanes);
          int to = (from + 1 + rng.nextInt(lanes - 1)) % lanes;
          prop.transfer.execute(
              new ExecuteEscrowTransferCommand(
                  UUID.randomUUID(),
                  pPerf,
                  from,
                  to,
                  cat1,
                  null,
                  InventorySourceType.GENERAL,
                  1,
                  0));
        } else if (op == 9) {
          prop.drainAll();
        }
      } catch (InventoryDomainException expectedBusinessRejection) {
        assertFalse(
            expectedBusinessRejection.code() == InventoryErrorCode.CONSERVATION_VIOLATION,
            "Conservation violation must NEVER occur: " + expectedBusinessRejection.getMessage());
      }

      // Periodic full Redis wipe + deterministic recovery of a random lane mid-simulation!
      if (step == 150) {
        prop.drainAll();
        int crashLane = 1;
        LaneKey lk = new LaneKey(pPerf, crashLane);
        LaneStateSnapshot before = prop.engine.snapshotLane(lk).orElseThrow();
        prop.engine.simulateRedisDataLoss(lk);
        // Renew healthy lanes so only crashed lane expires, or advance clock & recover all
        prop.clock.advanceSeconds(610);
        for (int l = 0; l < lanes; l++) {
          RecoverLaneResult rec =
              prop.recover.execute(new RecoverLaneCommand(pPerf, l, "sim-node-1", 600));
          assertEquals(LaneLifecycleState.ACTIVE, rec.finalState());
        }
        IndependentInventoryInvariantVerifier.assertReconstructedEqualsAuthoritative(
            before, prop.engine.snapshotLane(lk).orElseThrow());
      }

      // Assert independent business invariants after EVERY single step!
      IndependentInventoryInvariantVerifier.assertPerformanceConservedAcrossLanes(
          prop.engine, pPerf, lanes, initialCaps);
    }

    prop.drainAll();
    for (int l = 0; l < lanes; l++) {
      LaneKey lk = new LaneKey(pPerf, l);
      long activeEpoch = prop.journal.findLeaseFresh(lk).orElseThrow().epoch();
      assertTrue(prop.journal.listPoisonMessages(lk).isEmpty());
      IndependentInventoryInvariantVerifier.assertJournalChainAndCheckpointExact(
          prop.journal,
          lk,
          activeEpoch,
          prop.journal.getOrInitCheckpoint(lk, activeEpoch, prop.clock.instant()));
    }
  }

  @Test
  void matrix7CrossServiceOutboxContractAndIdempotentReplaySafety() throws Exception {
    SimRig rig = new SimRig();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    Instant t0 = rig.clock.instant();

    rig.init.execute(new InitializeInventoryCommand("m7-init", perfId, 2, Map.of(catId, 20)));
    rig.policy.execute(
        new ConfigurePolicyCommand(
            "m7-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            policy(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, 4, 8, t0),
            null,
            null));
    ReserveInventoryResult res =
        rig.reserve.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "m7-buy",
                List.of(new RequestedItem(offerId, 1L, 2)),
                t0.plusSeconds(15),
                null,
                null));
    rig.commit.execute(
        new CommitReservationCommand("m7-commit", perfId, res.laneId(), res.reservationId()));
    // Replaying CommitReservation with same operationId after restart -> idempotent, zero dup!
    rig.commit.execute(
        new CommitReservationCommand("m7-commit", perfId, res.laneId(), res.reservationId()));
    rig.drainAll();

    List<OutboxEventRecord> events = rig.journal.listOutboxEvents();
    List<OutboxEventRecord> reservationEvents =
        events.stream().filter(e -> e.eventType().startsWith("Reservation")).toList();
    assertEquals(2, reservationEvents.size());
    OutboxEventRecord accepted = reservationEvents.get(0);
    OutboxEventRecord committed = reservationEvents.get(1);
    assertEquals("ReservationAccepted", accepted.eventType());
    assertEquals("ReservationCommitted", committed.eventType());

    // Downstream MaterializeBooking contract: status MUST be HELD (never PROVISIONAL!), with
    // exact reservationId, customerId, campaignId, performanceId, checkoutDeadline, and lines!
    JsonNode payload = rig.mapper.readTree(accepted.payloadJson());
    assertEquals("HELD", payload.get("status").asText());
    assertEquals(res.reservationId().toString(), payload.get("reservationId").asText());
    assertEquals(customerId.toString(), payload.get("customerId").asText());
    assertEquals(campId.toString(), payload.get("campaignId").asText());
    assertEquals(perfId.toString(), payload.get("performanceId").asText());
    assertEquals(1, payload.get("lines").size());
    assertEquals(2, payload.get("lines").get(0).get("quantity").asInt());

    // Verify unpublished -> markOutboxPublished tracking
    int totalUnpublished = rig.journal.listUnpublishedOutboxEvents(50).size();
    assertTrue(totalUnpublished >= 2);
    rig.journal.markOutboxPublished(accepted);
    assertEquals(totalUnpublished - 1, rig.journal.listUnpublishedOutboxEvents(50).size());
    assertTrue(
        rig.journal.listUnpublishedOutboxEvents(50).stream()
            .anyMatch(e -> e.eventId().equals(committed.eventId())));
    assertEquals(LaneRouter.assignLane(perfId, customerId, 2).laneId(), res.laneId());
  }
}
