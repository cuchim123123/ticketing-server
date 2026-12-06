package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/**
 * Independent audit hardening tests proving fixes for defects discovered during Pass 1 verification
 * (multi-epoch idempotent replay, same-batch RESERVE+COMMIT outbox status, overlapping retry batch
 * crash safety, snapshot interval crossing, and guard finalization state checks).
 */
final class InventoryAuditHardeningTest {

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

  private static final class Harness {
    final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    final MutableClock clock = new MutableClock(Instant.parse("2026-12-06T00:00:00Z"));
    final Sha256HashAdapter hash = new Sha256HashAdapter();
    final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    final InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash, mapper);
    final InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    final InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    final LeaseOwnershipCoordinator ownership =
        new LeaseOwnershipCoordinator(journal, "audit-node-1", Duration.ofSeconds(3), 0L);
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
        new ProcessHandoffHandler(queue, journal, reconstructor, ids, clock, 5);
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
        worker.execute(new ProcessHandoffCommand(32));
      }
    }
  }

  private static OfferPolicy activeOffer(
      UUID offerId, UUID campId, UUID perfId, UUID catId, long version, Instant now) {
    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        catId,
        version,
        150_000L,
        "VND",
        InventorySourceType.GENERAL,
        null,
        now.minusSeconds(60),
        now.plusSeconds(86_400),
        now.plusSeconds(86_400),
        now.plusSeconds(172_800),
        600,
        4,
        10,
        false,
        true);
  }

  @Test
  void multiEpochIdempotentReplayAfterRecoveryReturnsHeldImmediately() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("me-init", perfId, 1, Map.of(catId, 20)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "me-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerId, campId, perfId, catId, 1L, t0),
            null,
            null));
    ReserveInventoryResult r1 =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "me-idem-key",
                List.of(new RequestedItem(offerId, 1L, 2)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, r1.outcome());
    assertEquals(3L, r1.sequence());
    h.drainAll();

    // Wipe Redis & recover to epoch=2 (where seq=0, ackedSeq=0 < r1.sequence()=3!)
    h.engine.simulateRedisDataLoss(lane0);
    h.clock.advanceSeconds(70);
    RecoverLaneResult rec =
        h.recover.execute(new RecoverLaneCommand(perfId, 0, "audit-node-1", 60));
    assertEquals(LaneLifecycleState.ACTIVE, rec.finalState());
    assertEquals(2L, rec.newEpoch());

    // Replaying epoch=1 idempotencyKey in epoch=2 MUST return HELD immediately with original
    // reservationId and frozen checkoutDeadline (NOT stuck in PROCESSING!).
    ReserveInventoryResult replay =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "me-idem-key",
                List.of(new RequestedItem(offerId, 1L, 2)),
                h.clock.instant().plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, replay.outcome());
    assertTrue(replay.replayed());
    assertEquals(r1.reservationId(), replay.reservationId());
    assertEquals(r1.checkoutDeadline(), replay.checkoutDeadline());
  }

  @Test
  void sameBatchReserveAndCommitPreservesHeldStatusOnReservationAcceptedOutbox() throws Exception {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("sb-init", perfId, 1, Map.of(catId, 10)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "sb-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerId, campId, perfId, catId, 1L, t0),
            null,
            null));
    h.drainAll();

    // Pause SQS send so RESERVE (seq=3) and COMMIT (seq=4) land in the EXACT SAME batch [3..4]!
    h.queue.injectFailNextSendBeforeEnqueue();
    ReserveInventoryResult r1 =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "sb-res",
                List.of(new RequestedItem(offerId, 1L, 2)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.PROCESSING, r1.outcome());

    // Clear publisher inflight state to simulate coalescing [3..4] into a single batch
    h.publisher.resetLane(lane0);
    h.commit.execute(new CommitReservationCommand("sb-com", perfId, 0, r1.reservationId()));
    h.drainAll();

    assertEquals(
        ReservationStatus.COMMITTED,
        h.journal.findJournaledReservation(r1.reservationId()).orElseThrow().status());

    List<OutboxEventRecord> events = h.journal.listOutboxEvents();
    List<OutboxEventRecord> reservationEvents =
        events.stream().filter(e -> e.eventType().startsWith("Reservation")).toList();
    assertEquals(2, reservationEvents.size());
    assertTrue(
        events.stream().anyMatch(e -> "OfferAvailabilityChanged".equals(e.eventType())),
        "ACTIVATE_POLICY must also emit OfferAvailabilityChanged outbox record");
    OutboxEventRecord accepted = reservationEvents.get(0);
    OutboxEventRecord committed = reservationEvents.get(1);
    assertEquals("ReservationAccepted", accepted.eventType());
    assertEquals("ReservationCommitted", committed.eventType());

    JsonNode acceptedNode = h.mapper.readTree(accepted.payloadJson());
    JsonNode committedNode = h.mapper.readTree(committed.payloadJson());
    assertEquals(
        "HELD",
        acceptedNode.get("status").asText(),
        "ReservationAccepted outbox event must carry HELD status even when COMMIT is in the same batch");
    assertEquals("COMMITTED", committedNode.get("status").asText());
  }

  @Test
  void overlappingBatchAfterAmbiguousCrashAppliesVerifiedSuffixAndRejectsTamperedPrefix() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);
    MutationChainVerifier verifier = new MutationChainVerifier(h.hash);

    h.init.execute(new InitializeInventoryCommand("ov-init", perfId, 1, Map.of(catId, 20)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "ov-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerId, campId, perfId, catId, 1L, t0),
            null,
            null));
    h.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perfId,
            "ov-res-1",
            List.of(new RequestedItem(offerId, 1L, 1)),
            t0.plusSeconds(15),
            null,
            null));
    h.drainAll(); // Applied seq 1..3

    // Build a valid overlapping batch [2..4] (simulating publisher crash after SQS accepted [2..3]
    // before Redis ackedSeq advanced, then restart sending [2..4])
    List<MutationBatch> existing = h.journal.listJournalBatches(lane0, 1L);
    List<MutationRecord> allRecords = new ArrayList<>();
    for (MutationBatch b : existing) {
      allRecords.addAll(b.records());
    }
    MutationRecord seq2 = allRecords.get(1);
    MutationRecord seq3 = allRecords.get(2);
    String ph4 = h.hash.sha256Hex("OP-4");
    String end4 = h.hash.chainHashHex(seq3.endHash() + "|1|4|" + ph4);
    MutationRecord seq4 =
        new MutationRecord(
            1L,
            4L,
            "op-4",
            seq2.mutationType(),
            ph4,
            seq3.endHash(),
            end4,
            t0,
            null,
            seq2.detailJson());
    List<MutationRecord> overlapRecords = List.of(seq2, seq3, seq4);
    MutationBatch validOverlap =
        new MutationBatch(
            lane0,
            1L,
            "audit-node-1",
            UUID.randomUUID(),
            2L,
            4L,
            seq2.priorHash(),
            end4,
            verifier.computeBatchPayloadHash(overlapRecords),
            overlapRecords);

    assertEquals(JournalApplyOutcome.APPLIED, h.journal.applyOrderedBatch(validOverlap, t0));
    assertEquals(4L, h.journal.getOrInitCheckpoint(lane0, 1L, t0).lastAppliedSeq());
    assertTrue(h.journal.listPoisonMessages(lane0).isEmpty());

    // Tampered overlapping batch [3..5] where seq=3 has a DIFFERENT payloadHash MUST be rejected!
    String evilPh3 = h.hash.sha256Hex("TAMPERED-3");
    String evilEnd3 = h.hash.chainHashHex(seq3.priorHash() + "|1|3|" + evilPh3);
    MutationRecord evilRec3 =
        new MutationRecord(
            1L,
            3L,
            "evil-3",
            seq3.mutationType(),
            evilPh3,
            seq3.priorHash(),
            evilEnd3,
            t0,
            null,
            "{}");
    String evilPh4 = h.hash.sha256Hex("EVIL-4");
    String evilEnd4 = h.hash.chainHashHex(evilEnd3 + "|1|4|" + evilPh4);
    MutationRecord evilRec4 =
        new MutationRecord(
            1L, 4L, "evil-4", seq3.mutationType(), evilPh4, evilEnd3, evilEnd4, t0, null, "{}");
    String evilPh5 = h.hash.sha256Hex("EVIL-5");
    String evilEnd5 = h.hash.chainHashHex(evilEnd4 + "|1|5|" + evilPh5);
    MutationRecord evilRec5 =
        new MutationRecord(
            1L, 5L, "evil-5", seq3.mutationType(), evilPh5, evilEnd4, evilEnd5, t0, null, "{}");
    List<MutationRecord> evilRecords = List.of(evilRec3, evilRec4, evilRec5);
    MutationBatch tamperedOverlap =
        new MutationBatch(
            lane0,
            1L,
            "audit-node-1",
            UUID.randomUUID(),
            3L,
            5L,
            seq3.priorHash(),
            evilEnd5,
            verifier.computeBatchPayloadHash(evilRecords),
            evilRecords);

    assertEquals(
        JournalApplyOutcome.CONFLICTING_DUPLICATE,
        h.journal.applyOrderedBatch(tamperedOverlap, t0));
  }

  @Test
  void finalizeGuardRejectsHeldReservationAndSnapshotCrossesIntervalOnMultiRecordBatches() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("fg-init", perfId, 1, Map.of(catId, 30)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "fg-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerId, campId, perfId, catId, 1L, t0),
            null,
            null));
    ReserveInventoryResult held =
        h.reserve.execute(
            new ReserveInventoryCommand(
                custId,
                campId,
                perfId,
                "fg-held",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    InventoryDomainException ex =
        assertThrows(
            InventoryDomainException.class,
            () ->
                h.finalizeGuard.execute(
                    new FinalizeGuardCommand("fg-early", perfId, 0, custId, held.reservationId())));
    assertEquals(InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT, ex.code());

    // Push past snapshotInterval=5 with multi-record batch crossing 5 (e.g. 4..7)
    h.drainAll();
    h.queue.injectFailNextSendBeforeEnqueue();
    h.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perfId,
            "snap-4",
            List.of(new RequestedItem(offerId, 1L, 1)),
            t0.plusSeconds(15),
            null,
            null));
    h.publisher.resetLane(lane0);
    h.queue.injectFailNextSendBeforeEnqueue();
    h.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perfId,
            "snap-5",
            List.of(new RequestedItem(offerId, 1L, 1)),
            t0.plusSeconds(15),
            null,
            null));
    h.publisher.resetLane(lane0);
    h.reserve.execute(
        new ReserveInventoryCommand(
            UUID.randomUUID(),
            campId,
            perfId,
            "snap-6",
            List.of(new RequestedItem(offerId, 1L, 1)),
            t0.plusSeconds(15),
            null,
            null));
    h.drainAll();

    // Batch [4..6] crossed interval=5 without landing on toSeq=5 -> certified snapshot MUST update!
    var snap = h.journal.findLatestCertifiedSnapshot(lane0).orElseThrow();
    assertEquals(6L, snap.sequence());
  }

  @Test
  void journalLagBackpressureThrottlesProducerWhenConsumerFallsBehindAndRecoversAfterDrain() {
    Harness h = new Harness();
    // Create a tight journal-lag publisher (maxJournalLagPerLane = 2) wired to worker lag observer!
    OrderedLaneMutationPublisher tightPub =
        new OrderedLaneMutationPublisher(
            h.engine, h.queue, h.ownership, h.hash, h.clock, 16, 180_000, 64, 2, 2_000L);
    var init = new InitializeInventoryHandler(h.engine, tightPub, h.ownership, 60, h.clock);
    var pol = new ConfigurePolicyHandler(h.engine, tightPub, h.ownership, h.clock);
    var res = new ReserveInventoryHandler(h.engine, tightPub, h.ownership, h.hash, h.ids, h.clock);
    var worker =
        new ProcessHandoffHandler(
            h.queue, h.journal, h.reconstructor, h.ids, h.clock, 50, tightPub, null);

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();

    init.execute(new InitializeInventoryCommand("lag-init", perfId, 1, Map.of(catId, 20)));
    pol.execute(
        new ConfigurePolicyCommand(
            "lag-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerId, campId, perfId, catId, 1L, t0),
            null,
            null));
    // Now ackedSeq=2, observedJournalAppliedSeq=0 -> journalLag=2 >= maxJournalLagPerLane(2)!
    InventoryDomainException throttled =
        assertThrows(
            InventoryDomainException.class,
            () ->
                res.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "lag-blocked",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        t0.plusSeconds(15),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE, throttled.code());

    // Once persistence worker drains SQS FIFO and updates lagObserver -> lag drops to 0 -> resumes!
    while (h.queue.pendingDepth() > 0) {
      worker.execute(new ProcessHandoffCommand(16));
    }
    assertEquals(0L, tightPub.maxObservedJournalLag());
    ReserveInventoryResult accepted =
        res.execute(
            new ReserveInventoryCommand(
                UUID.randomUUID(),
                campId,
                perfId,
                "lag-ok",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, accepted.outcome());
  }

  @Test
  void backgroundOutboxFlushCompletesProcessingReservationWithoutClientRetry() {
    Harness h = new Harness();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    Instant t0 = h.clock.instant();
    LaneKey lane0 = new LaneKey(perfId, 0);

    h.init.execute(new InitializeInventoryCommand("bg-init", perfId, 1, Map.of(catId, 10)));
    h.policy.execute(
        new ConfigurePolicyCommand(
            "bg-act",
            "ACTIVATE_POLICY",
            perfId,
            campId,
            activeOffer(offerId, campId, perfId, catId, 1L, t0),
            null,
            null));
    h.drainAll();

    // Inject transient SQS outage -> reservation returns 202 PROCESSING with unacked outbox entry
    h.queue.injectFailNextSendBeforeEnqueue();
    ReserveInventoryResult r1 =
        h.reserve.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "bg-flush-op",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(15),
                null,
                null));
    assertEquals(ReserveOutcome.PROCESSING, r1.outcome());
    assertEquals(1L, h.engine.pendingOutboxCount(lane0));

    // Background flusher iterates locallyOwnedActiveLeases and flushes without client POST retry!
    int flushed = 0;
    for (var lease : h.ownership.locallyOwnedActiveLeases(h.clock.instant())) {
      if (h.engine.pendingOutboxCount(lease.laneKey()) > 0L) {
        flushed += h.publisher.flushPending(lease.laneKey(), lease, h.clock.instant());
      }
    }
    assertEquals(1, flushed);
    assertEquals(0L, h.engine.pendingOutboxCount(lane0));
    h.drainAll();
    assertEquals(
        ReservationStatus.HELD,
        h.journal.findJournaledReservation(r1.reservationId()).orElseThrow().status());
  }
}
