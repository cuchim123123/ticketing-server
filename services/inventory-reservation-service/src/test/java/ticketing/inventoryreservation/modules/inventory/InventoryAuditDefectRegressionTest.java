package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalApplyOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.queries.getperformanceinventory.GetPerformanceInventoryQuery;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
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
 * Red-to-green regression suite reproducing confirmed b4e3cbe defects across conservation (C01),
 * ordered publishing & durable ACK (C02), distributed ownership (C03), transactional journal &
 * poison handling (C04), and deterministic recovery (C05).
 */
final class InventoryAuditDefectRegressionTest {

  private static final class MutableClock extends Clock {
    private final AtomicReference<Instant> now;

    private MutableClock(Instant start) {
      this.now = new AtomicReference<>(start);
    }

    private void advanceSeconds(long seconds) {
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

  private static final class Harness {
    final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    final MutableClock clock = new MutableClock(Instant.parse("2026-12-01T10:00:00Z"));
    final Sha256HashAdapter hash = new Sha256HashAdapter();
    final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    final InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash, mapper);
    final InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    final InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    final LeaseOwnershipCoordinator ownership = new LeaseOwnershipCoordinator(journal, "node-A");
    final OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(engine, queue, ownership, hash, clock);
    final DeterministicLaneStateReconstructor reconstructor =
        new DeterministicLaneStateReconstructor(hash, mapper);

    final InitializeInventoryHandler init =
        new InitializeInventoryHandler(engine, publisher, ownership, 60, clock);
    final ConfigurePolicyHandler policy =
        new ConfigurePolicyHandler(engine, publisher, ownership, clock);
    final ReserveInventoryHandler reserve =
        new ReserveInventoryHandler(engine, publisher, ownership, hash, ids, clock);
    final CommitReservationHandler commit =
        new CommitReservationHandler(engine, publisher, ownership, clock);
    final FinalizeGuardHandler finalizeGuard =
        new FinalizeGuardHandler(engine, publisher, ownership, clock);
    final ProcessHandoffHandler worker =
        new ProcessHandoffHandler(queue, journal, reconstructor, ids, clock);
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
    final GetPerformanceInventoryHandler inspect =
        new GetPerformanceInventoryHandler(engine, journal, clock);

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
      InventorySourceType sourceType,
      Integer cap,
      int customerLimit,
      Instant now) {
    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        catId,
        1L,
        100_000L,
        "VND",
        sourceType,
        cap,
        now.minusSeconds(60),
        now.plusSeconds(3600),
        now.plusSeconds(3600),
        now.plusSeconds(7200),
        600,
        customerLimit,
        false,
        true);
  }

  @Test
  void c01RepeatedOfferInSingleBasketMustRejectCleanlyWithoutPartialMutation() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();

    h.init.execute(new InitializeInventoryCommand("init-dup", perfId, 1, Map.of(catId, 5)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-dup",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, 10, t0),
            null,
            null));

    InventoryDomainException ex =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "dup-offer-basket",
                        List.of(
                            new RequestedItem(offerId, 1L, 3), new RequestedItem(offerId, 1L, 3)),
                        t0.plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.INSUFFICIENT_STOCK, ex.code());

    var cat =
        h.inspect
            .execute(new GetPerformanceInventoryQuery(perfId))
            .inventory()
            .categories()
            .get(catId);
    assertEquals(5, cat.generalAvailable());
    assertEquals(0, cat.held());
    assertTrue(cat.conserved());
  }

  @Test
  void c01DifferentOffersSharingSameGeneralSourceMustAggregateBeforeValidation() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerA = UUID.randomUUID();
    UUID offerB = UUID.randomUUID();
    Instant t0 = h.clock.instant();

    h.init.execute(new InitializeInventoryCommand("init-shared", perfId, 1, Map.of(catId, 5)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-a",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerA, campId, perfId, catId, InventorySourceType.GENERAL, null, 10, t0),
            null,
            null));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-b",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerB, campId, perfId, catId, InventorySourceType.GENERAL, null, 10, t0),
            null,
            null));

    InventoryDomainException ex =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "shared-source-basket",
                        List.of(new RequestedItem(offerA, 1L, 3), new RequestedItem(offerB, 1L, 3)),
                        t0.plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.INSUFFICIENT_STOCK, ex.code());

    var cat =
        h.inspect
            .execute(new GetPerformanceInventoryQuery(perfId))
            .inventory()
            .categories()
            .get(catId);
    assertEquals(5, cat.generalAvailable());
    assertEquals(0, cat.held());
  }

  @Test
  void c01GeneralOfferQuantityCapMustBeDisjointlySplitAcrossLanes() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();

    h.init.execute(new InitializeInventoryCommand("init-cap", perfId, 4, Map.of(catId, 100)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-cap",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, 8, 10, t0),
            null,
            8));

    int totalReserved = 0;
    for (int i = 0; i < 40; i++) {
      try {
        ReserveInventoryResult res =
            h.reserve.execute(
                new ReserveInventoryCommand(
                    new UUID(0L, i + 100L),
                    campId,
                    perfId,
                    "cap-buyer-" + i,
                    List.of(new RequestedItem(offerId, 1L, 1)),
                    t0.plusSeconds(15),
                    null,
                    null));
        if (res.outcome() == ReserveOutcome.HELD) {
          totalReserved++;
        }
      } catch (InventoryDomainException expected) {
        assertEquals(InventoryErrorCode.OFFER_CAP_EXCEEDED, expected.code());
      }
    }
    assertEquals(8, totalReserved, "GENERAL offer cap=8 must not oversell across 4 lanes");
  }

  @Test
  void c01TransferSourceDebitQuotaFailureMustNotCorruptStock() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();

    h.init.execute(new InitializeInventoryCommand("init-xfer", perfId, 2, Map.of(catId, 20)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-xfer",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, 4, 4, t0),
            null,
            4));

    LaneKey lane0 = new LaneKey(perfId, 0);
    assertThrows(
        InventoryDomainException.class,
        () ->
            h.engine.executeTransferSourceDebit(
                lane0,
                1L,
                "node-A",
                UUID.randomUUID(),
                catId,
                offerId,
                InventorySourceType.GENERAL,
                5,
                10,
                t0));

    var bucket = h.engine.snapshotLane(lane0).orElseThrow().categoryBuckets().get(catId);
    assertEquals(10, bucket.generalAvailable(), "Failed debit must leave general stock untouched");
    assertEquals(0, bucket.inTransit());
  }

  @Test
  void c02LaterAckMustNeverPromoteEarlierUnackedReservationToHeld() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("init-ack", perfId, 1, Map.of(catId, 10)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-ack",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, 4, t0),
            null,
            null));
    h.drainAll();

    // Fail SQS publish on seq=3 -> r1 must remain PROVISIONAL and return PROCESSING
    UUID customer1 = UUID.randomUUID();
    h.queue.injectFailNextSendBeforeEnqueue();
    ReserveInventoryResult r1 =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customer1,
                campId,
                perfId,
                "unacked-1",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.PROCESSING, r1.outcome());
    assertEquals(2L, h.engine.readAckedSequence(lane0, 1L));

    // Attempt seq=4 while SQS still fails -> BOTH seq=3 and seq=4 remain PROVISIONAL/PROCESSING
    UUID customer2 = UUID.randomUUID();
    h.queue.injectFailNextSendBeforeEnqueue();
    ReserveInventoryResult r2 =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customer2,
                campId,
                perfId,
                "second-2",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.PROCESSING, r2.outcome());

    // Non-contiguous ACK attempt skipping seq=3 MUST be rejected!
    assertFalse(h.engine.acknowledgeOutboxPrefix(lane0, 1L, "node-A", 4L, 4L, t0));
    assertEquals(2L, h.engine.readAckedSequence(lane0, 1L));
    assertEquals(
        ReservationStatus.PROVISIONAL,
        h.engine.findReservation(lane0, r1.reservationId()).orElseThrow().status(),
        "Unacked reservation seq=3 must never be promoted to HELD by out-of-order seq=4");

    // Once SQS recovers, retrying r1 delivers immutable batch [3..3] (ackedSeq=3), then r2
    // delivers [4..4] (ackedSeq=4), promoting each ONLY when its contiguous prefix is ACKed!
    ReserveInventoryResult r1Replay =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customer1,
                campId,
                perfId,
                "unacked-1",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, r1Replay.outcome());
    assertEquals(3L, h.engine.readAckedSequence(lane0, 1L));

    ReserveInventoryResult r2Replay =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customer2,
                campId,
                perfId,
                "second-2",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, r2Replay.outcome());
    assertEquals(4L, h.engine.readAckedSequence(lane0, 1L));
    h.drainAll();
    assertTrue(h.journal.listPoisonMessages(lane0).isEmpty());
    assertEquals(4L, h.journal.getOrInitCheckpoint(lane0, 1L, t0).lastAppliedSeq());
  }

  @Test
  void c02NonReserveRetryAfterSqsFailureMustNotDropBatchAndCreateGap() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();

    h.init.execute(new InitializeInventoryCommand("init-com", perfId, 1, Map.of(catId, 10)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-com",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, 4, t0),
            null,
            null));
    ReserveInventoryResult res =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "res-for-commit",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    h.drainAll();

    // Commit fails SQS send -> retry with same opId must still deliver commit batch to SQS!
    h.queue.injectFailNextSendBeforeEnqueue();
    assertThrows(
        InventoryDomainException.class,
        () ->
            h.commit.execute(
                new CommitReservationCommand("com-retry-1", perfId, 0, res.reservationId())));

    h.commit.execute(new CommitReservationCommand("com-retry-1", perfId, 0, res.reservationId()));
    h.finalizeGuard.execute(
        new FinalizeGuardCommand("fg-after-com", perfId, 0, customerId, res.reservationId()));
    h.drainAll();

    LaneKey lane0 = new LaneKey(perfId, 0);
    assertTrue(
        h.journal.listPoisonMessages(lane0).isEmpty(),
        "Retried commit must deliver its batch and never cause GAP_DETECTED poison");
    assertEquals(
        h.engine.snapshotLane(lane0).orElseThrow().sequence(),
        h.journal.getOrInitCheckpoint(lane0, 1L, t0).lastAppliedSeq());
  }

  @Test
  void c04GapDetectedMustQuarantineLaneAndDuplicateWithDifferentPayloadMustReject() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("init-gap", perfId, 1, Map.of(catId, 10)));
    h.drainAll();

    // Conflicting duplicate at seq=1 with different payloadHash (valid internal hash chain!)
    // MUST return CONFLICTING_DUPLICATE, never DUPLICATE!
    String diffPh = h.hash.sha256Hex("DIFFERENT_PAYLOAD");
    String diffEnd = h.hash.chainHashHex("GENESIS|1|1|" + diffPh);
    MutationRecord fakeRec =
        new MutationRecord(
            1L,
            1L,
            "evil-op",
            MutationType.INIT_CAPACITY,
            diffPh,
            "GENESIS",
            diffEnd,
            t0,
            null,
            "{}");
    String diffBatchPh = h.hash.sha256Hex("1:" + diffPh + ":" + diffEnd + "|");
    MutationBatch conflicting =
        new MutationBatch(
            lane0,
            1L,
            "node-A",
            UUID.randomUUID(),
            1L,
            1L,
            "GENESIS",
            diffEnd,
            diffBatchPh,
            List.of(fakeRec));
    JournalApplyOutcome status = h.journal.applyOrderedBatch(conflicting, t0);
    assertEquals(
        JournalApplyOutcome.CONFLICTING_DUPLICATE,
        status,
        "Duplicate sequence with different payload must be rejected as conflict");
    assertNotEquals(JournalApplyOutcome.DUPLICATE, status);

    // Enqueue a valid-hash gap batch (seq 5 when checkpoint is 1) -> must quarantine lane!
    String gapPh = h.hash.sha256Hex("GAP_PAYLOAD");
    String gapEnd = h.hash.chainHashHex("UNKNOWN_PRIOR|1|5|" + gapPh);
    MutationRecord gapRec =
        new MutationRecord(
            1L,
            5L,
            "gap-op",
            MutationType.FINALIZE_GUARD,
            gapPh,
            "UNKNOWN_PRIOR",
            gapEnd,
            t0,
            null,
            "{}");
    String gapBatchPh = h.hash.sha256Hex("5:" + gapPh + ":" + gapEnd + "|");
    MutationBatch gapBatch =
        new MutationBatch(
            lane0,
            1L,
            "node-A",
            UUID.randomUUID(),
            5L,
            5L,
            "UNKNOWN_PRIOR",
            gapEnd,
            gapBatchPh,
            List.of(gapRec));
    h.queue.sendMutationBatch(gapBatch, t0);
    h.drainAll();

    assertEquals(
        LaneLifecycleState.QUARANTINED,
        h.journal.findLeaseFresh(lane0).orElseThrow().state(),
        "Unresolved sequence gap must quarantine lane");
  }

  @Test
  void c05RecoveryMustReplayJournalBeyondStaleSnapshotAndRejectPoisonedOrBogusSnapshots() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("init-rec", perfId, 1, Map.of(catId, 10)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "act-rec",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            offer(offerId, campId, perfId, catId, InventorySourceType.GENERAL, null, 4, t0),
            null,
            null));
    h.drainAll();

    // Save snapshot at seq=2, then reserve seq=3 and wipe Redis BEFORE ProcessHandoff runs
    LaneStateSnapshot staleAtSeq2 = h.journal.findLatestCertifiedSnapshot(lane0).orElseThrow();
    ReserveInventoryResult r3 =
        h.reserve.execute(
            new ReserveInventoryCommand(
                UUID.randomUUID(),
                campId,
                perfId,
                "res-after-snap",
                List.of(new RequestedItem(offerId, 1L, 3)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, r3.outcome());
    // Redis crashed/wiped BEFORE worker consumed seq=3 from SQS!
    h.engine.simulateRedisWipe(lane0);
    // Keep certified snapshot pinned at seq=2 (simulating stale snapshot behind journal)
    h.journal.saveCertifiedSnapshot(staleAtSeq2);

    h.clock.advanceSeconds(66);
    RecoverLaneResult recovered =
        h.recover.execute(new RecoverLaneCommand(perfId, 0, "node-B", 60));
    assertEquals(LaneLifecycleState.ACTIVE, recovered.finalState());
    assertEquals(2L, recovered.newEpoch());

    // Reconstructed Redis MUST include seq=3 (G=7, H=3, reservation r3 present)!
    LaneStateSnapshot rebuilt = h.engine.snapshotLane(lane0).orElseThrow();
    assertEquals(7, rebuilt.categoryBuckets().get(catId).generalAvailable());
    assertEquals(3, rebuilt.categoryBuckets().get(catId).held());
    assertTrue(rebuilt.reservations().containsKey(r3.reservationId()));

    // Unresolved poison before seal MUST quarantine instead of activating!
    h.journal.stagePoisonMessage(
        new PoisonRecord("p-unresolved", lane0, 2L, "msg-1", "GAP_DETECTED", h.clock.instant()));
    h.clock.advanceSeconds(66);
    RecoverLaneResult quarantined =
        h.recover.execute(new RecoverLaneCommand(perfId, 0, "node-C", 60));
    assertEquals(
        LaneLifecycleState.QUARANTINED,
        quarantined.finalState(),
        "Lane with unresolved poison on oldEpoch must be quarantined, never activated");
    assertFalse(h.journal.findLeaseFresh(lane0).orElseThrow().isValidAt(h.clock.instant()));
  }
}
