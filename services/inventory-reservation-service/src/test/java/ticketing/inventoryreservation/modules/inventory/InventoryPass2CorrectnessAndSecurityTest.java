package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryMetricsPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.S3CertifiedSnapshotBlobStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;
import ticketing.inventoryreservation.modules.inventory.infrastructure.workers.InventoryRuntimeWorkers;

/**
 * Pass 2 adversarial and regression test suite covering AUD-07 through AUD-12: terminal CANCELLED
 * lane semantics, compressed large snapshot integrity & monotonic CAS, exclusive recovery claim &
 * shared durable lag backpressure, complete cancellation barrier & consistent enumeration,
 * server-authoritative permits & RESTRICTED group eligibility, and zero fabricated defaults with
 * conservation-exact signed-delta allocation adjustments.
 */
final class InventoryPass2CorrectnessAndSecurityTest {

  static final class MutableClock extends Clock {
    private Instant now;

    MutableClock(Instant start) {
      this.now = start;
    }

    void advanceSeconds(long seconds) {
      this.now = this.now.plusSeconds(seconds);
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
      return now;
    }
  }

  private static final class TestNode {
    final MutableClock clock;
    final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    final Sha256HashAdapter hash = new Sha256HashAdapter();
    final UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    final InMemoryInventoryJournalStore journal;
    final InMemoryLuaLaneEngine engine;
    final InMemoryFifoHandoffQueue queue;
    final LeaseOwnershipCoordinator ownership;
    final OrderedLaneMutationPublisher publisher;
    final DeterministicLaneStateReconstructor reconstructor;
    final InitializeInventoryHandler init;
    final ConfigurePolicyHandler policy;
    final ReserveInventoryHandler reserve;
    final ManageGrantBindingHandler binding;
    final CommitReservationHandler commit;
    final FinalizeGuardHandler finalizeGuard;
    final ReleaseReservationHandler release;
    final RestoreOrRetireHandler restoreOrRetire;
    final ExecuteEscrowTransferHandler transfer;
    final ProcessHandoffHandler handoff;
    final RecoverLaneHandler recover;
    final List<SendMessageRequest> sentSqs = new ArrayList<>();
    final InventoryRuntimeWorkers workers;

    TestNode(Instant start, int maxJournalLag) {
      this.clock = new MutableClock(start);
      this.journal = new InMemoryInventoryJournalStore(hash, mapper);
      this.engine = new InMemoryLuaLaneEngine(hash, mapper);
      this.queue = new InMemoryFifoHandoffQueue();
      this.ownership = new LeaseOwnershipCoordinator(journal, "inv-pass2-a");
      this.publisher =
          new OrderedLaneMutationPublisher(
              engine, queue, ownership, hash, clock, 16, 180_000, 128, maxJournalLag, 2_000L);
      this.publisher.attachJournalStore(journal);
      this.reconstructor = new DeterministicLaneStateReconstructor(hash, mapper);
      this.init = new InitializeInventoryHandler(engine, publisher, ownership, 60, clock);
      this.policy = new ConfigurePolicyHandler(engine, publisher, ownership, clock);
      this.reserve = new ReserveInventoryHandler(engine, publisher, ownership, hash, ids, clock);
      this.binding = new ManageGrantBindingHandler(engine, publisher, ownership, clock);
      this.commit = new CommitReservationHandler(engine, publisher, ownership, clock);
      this.finalizeGuard = new FinalizeGuardHandler(engine, publisher, ownership, clock);
      this.release = new ReleaseReservationHandler(engine, publisher, ownership, clock);
      this.restoreOrRetire = new RestoreOrRetireHandler(engine, publisher, ownership, clock);
      this.transfer =
          new ExecuteEscrowTransferHandler(engine, publisher, ownership, journal, clock);
      this.handoff =
          new ProcessHandoffHandler(
              queue,
              journal,
              reconstructor,
              ids,
              clock,
              50,
              null,
              null,
              InventoryMetricsPort.NOOP,
              engine);
      this.recover =
          new RecoverLaneHandler(
              engine,
              queue,
              journal,
              handoff,
              reconstructor,
              publisher,
              ids,
              ownership.clockSkewMargin(),
              clock);

      SqsClient mockSqs = mock(SqsClient.class);
      when(mockSqs.getQueueUrl(any(GetQueueUrlRequest.class)))
          .thenAnswer(
              inv ->
                  GetQueueUrlResponse.builder()
                      .queueUrl(
                          "http://local/"
                              + inv.getArgument(0, GetQueueUrlRequest.class).queueName())
                      .build());
      when(mockSqs.sendMessage(any(SendMessageRequest.class)))
          .thenAnswer(
              inv -> {
                sentSqs.add(inv.getArgument(0, SendMessageRequest.class));
                return SendMessageResponse.builder()
                    .messageId(UUID.randomUUID().toString())
                    .build();
              });
      @SuppressWarnings("unchecked")
      KafkaTemplate<String, String> mockKafka = mock(KafkaTemplate.class);
      this.workers =
          new InventoryRuntimeWorkers(
              true,
              handoff,
              init,
              policy,
              commit,
              finalizeGuard,
              release,
              restoreOrRetire,
              transfer,
              recover,
              engine,
              publisher,
              journal,
              ownership,
              queue,
              ids,
              null,
              mockSqs,
              mockKafka,
              mapper,
              clock,
              "inventory.commands.fifo",
              "inventory-recovery.fifo",
              "booking.commands.fifo",
              "catalog.replies.fifo",
              "campaign.replies.fifo",
              "inventory.events",
              60);
    }

    void drainAll() {
      for (int i = 0; i < 64; i++) {
        var r = handoff.execute(new ProcessHandoffCommand(64));
        if (r.appliedBatches() + r.duplicateBatches() + r.sealsProcessed() + r.poisonStaged()
            == 0) {
          break;
        }
      }
    }
  }

  @Test
  void
      aud07AndAud10CancellationBarrierFlushesSealsMarksCancelledRefusesRecoveryAndEmitsSingleBookingCommand()
          throws Exception {
    Instant t0 = Instant.parse("2026-12-10T10:00:00Z");
    TestNode node = new TestNode(t0, 500);

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();

    node.init.execute(new InitializeInventoryCommand("init-cancel", perfId, 4, Map.of(catId, 100)));
    OfferPolicy offer =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            150_000L,
            "VND",
            InventorySourceType.GENERAL,
            100,
            t0.minusSeconds(60),
            t0.plusSeconds(3600),
            t0.plusSeconds(3600),
            t0.plusSeconds(7200),
            600,
            4,
            4,
            false,
            true);
    node.policy.execute(
        new ConfigurePolicyCommand(
            "act-cancel", "ACTIVATE_POLICY", perfId, campId, offer, null, 100));

    // Reserve across multiple customers (some left in Redis outbox / SQS FIFO before barrier)
    List<UUID> reservedIds = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      var res =
          node.reserve.execute(
              new ReserveInventoryCommand(
                  UUID.randomUUID(),
                  campId,
                  perfId,
                  "cancel-idem-" + i,
                  List.of(new RequestedItem(offerId, 1L, 1)),
                  t0.plusSeconds(600),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, res.outcome());
      reservedIds.add(res.reservationId());
    }

    // Execute cancellation barrier WITHOUT pre-draining persistence manually -> barrier must flush,
    // seal, drain, mark all 4 lanes CANCELLED, enumerate all 6 reservations consistently, and emit
    // 1 CancellationBarrierAck + 1 performance-scoped HandleOrganizerCancellation command.
    String cancelMsg =
        "{\"commandType\":\"PerformanceCancellationBarrier\",\"operationId\":\"cancel-op-1\","
            + "\"payload\":{\"performanceId\":\""
            + perfId
            + "\",\"reason\":\"VENUE_CLOSED\"}}";
    assertTrue(node.workers.dispatchPeerCommand(cancelMsg));

    for (int l = 0; l < 4; l++) {
      LaneKey lk = new LaneKey(perfId, l);
      var lease = node.journal.findLeaseFresh(lk).orElseThrow();
      assertEquals(LaneLifecycleState.CANCELLED, lease.state());
      assertTrue(node.journal.getOrInitCheckpoint(lk, lease.epoch(), t0).sealed());
    }

    // Advance past lease expiry + clock skew -> RecoverLaneHandler MUST refuse to resurrect!
    node.clock.advanceSeconds(120);
    for (int l = 0; l < 4; l++) {
      var recRes = node.recover.execute(new RecoverLaneCommand(perfId, l, "inv-pass2-b", 60));
      assertEquals(LaneLifecycleState.CANCELLED, recRes.finalState());
      assertEquals(1L, recRes.newEpoch());
    }

    // Autonomous recovery step must also leave every lane CANCELLED.
    node.workers.runAutonomousRecoveryStep();
    for (int l = 0; l < 4; l++) {
      assertEquals(
          LaneLifecycleState.CANCELLED,
          node.journal.findLeaseFresh(new LaneKey(perfId, l)).orElseThrow().state());
    }

    // Subsequent reservation attempts against CANCELLED performance fail closed.
    InventoryDomainException postCancelEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "post-cancel-res",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        node.clock.instant().plusSeconds(600),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, postCancelEx.code());

    // Exactly 1 CancellationBarrierAck containing all 6 reservations + 1 performance-scoped
    // HandleOrganizerCancellation command (not 6 separate per-reservation commands!).
    long ackCount =
        node.sentSqs.stream()
            .filter(m -> m.messageBody().contains("CancellationBarrierAck"))
            .count();
    long bookingCancelCount =
        node.sentSqs.stream()
            .filter(m -> m.messageBody().contains("HandleOrganizerCancellation"))
            .count();
    assertEquals(1L, ackCount);
    assertEquals(1L, bookingCancelCount);
    SendMessageRequest ackReq =
        node.sentSqs.stream()
            .filter(m -> m.messageBody().contains("CancellationBarrierAck"))
            .findFirst()
            .orElseThrow();
    for (UUID resId : reservedIds) {
      assertTrue(
          ackReq.messageBody().contains(resId.toString()),
          "CancellationBarrierAck missing reservation " + resId);
    }
  }

  @Test
  void aud08LargeLaneSnapshotExceeding400KbCompressesVerifiesSha256AndEnforcesMonotonicPointerCas()
      throws Exception {
    Instant t0 = Instant.parse("2026-12-10T10:00:00Z");
    TestNode node = new TestNode(t0, 5_000);
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);

    node.init.execute(new InitializeInventoryCommand("init-big", perfId, 1, Map.of(catId, 3_000)));
    OfferPolicy offer =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            100_000L,
            "VND",
            InventorySourceType.GENERAL,
            null,
            t0.minusSeconds(60),
            t0.plusSeconds(3600),
            t0.plusSeconds(3600),
            t0.plusSeconds(7200),
            600,
            4,
            4,
            false,
            true);
    node.policy.execute(
        new ConfigurePolicyCommand(
            "act-big", "ACTIVATE_POLICY", perfId, campId, offer, null, null));

    // Create 2,000 reservations in a single lane (> 800 KB uncompressed JSON > DynamoDB 400 KB
    // limit)
    for (int i = 0; i < 2_000; i++) {
      var res =
          node.reserve.execute(
              new ReserveInventoryCommand(
                  UUID.randomUUID(),
                  campId,
                  perfId,
                  "big-idem-" + i,
                  List.of(new RequestedItem(offerId, 1L, 1)),
                  t0.plusSeconds(600),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, res.outcome());
    }
    node.drainAll();

    LaneStateSnapshot bigSnap = node.engine.snapshotLane(lane0).orElseThrow();
    assertEquals(2_000, bigSnap.reservations().size());
    byte[] rawBytes = node.mapper.writeValueAsBytes(bigSnap);
    assertTrue(rawBytes.length > 400_000, "Raw snapshot must exceed DynamoDB 400KB item cap");

    // S3 GZIP + SHA-256 round-trip & tamper detection through S3CertifiedSnapshotBlobStore
    S3Client mockS3 = mock(S3Client.class);
    Map<String, byte[]> s3Objects = new java.util.concurrent.ConcurrentHashMap<>();
    when(mockS3.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
        .thenAnswer(
            inv -> {
              PutObjectRequest req = inv.getArgument(0);
              RequestBody body = inv.getArgument(1);
              byte[] bytes = body.contentStreamProvider().newStream().readAllBytes();
              s3Objects.put(req.bucket() + "/" + req.key(), bytes);
              return PutObjectResponse.builder().build();
            });
    when(mockS3.getObjectAsBytes(any(GetObjectRequest.class)))
        .thenAnswer(
            inv -> {
              GetObjectRequest req = inv.getArgument(0);
              byte[] bytes = s3Objects.get(req.bucket() + "/" + req.key());
              return ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), bytes);
            });
    S3CertifiedSnapshotBlobStore blobStore =
        new S3CertifiedSnapshotBlobStore(mockS3, "ticketing-inventory-snapshots");
    var storedBlob =
        blobStore.putCompressedSnapshot(lane0, bigSnap.epoch(), bigSnap.sequence(), rawBytes);
    assertTrue(
        storedBlob.compressedBytes() < rawBytes.length / 2,
        "GZIP must substantially compress snapshot");
    byte[] roundTripped =
        blobStore.fetchAndVerify(
            storedBlob.bucket(), storedBlob.objectKey(), storedBlob.sha256Hex());
    assertEquals(rawBytes.length, roundTripped.length);

    byte[] tampered = s3Objects.get(storedBlob.bucket() + "/" + storedBlob.objectKey()).clone();
    tampered[tampered.length - 1] ^= 0x55;
    s3Objects.put(storedBlob.bucket() + "/" + storedBlob.objectKey(), tampered);
    InventoryDomainException corruptEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                blobStore.fetchAndVerify(
                    storedBlob.bucket(), storedBlob.objectKey(), storedBlob.sha256Hex()));
    assertEquals(InventoryErrorCode.CONSERVATION_VIOLATION, corruptEx.code());

    // Monotonic (epoch, sequence) snapshot pointer CAS: saving a stale snapshot must NOT overwrite
    // newer
    LaneStateSnapshot newerSnap = node.journal.findLatestCertifiedSnapshot(lane0).orElseThrow();
    assertTrue(newerSnap.sequence() >= 2_000L);
    LaneStateSnapshot staleSnap =
        new LaneStateSnapshot(
            lane0,
            newerSnap.epoch(),
            10L,
            "STALE_HASH",
            LaneLifecycleState.ACTIVE,
            newerSnap.categoryBuckets(),
            newerSnap.offerPolicies(),
            newerSnap.remainingQuotaByOffer(),
            newerSnap.customerAllowanceUsed(),
            newerSnap.activeGuardsByCustomer(),
            newerSnap.permitBindings(),
            Map.of(),
            Map.of(),
            Map.of(),
            t0);
    node.journal.saveCertifiedSnapshot(staleSnap);
    assertEquals(
        newerSnap.sequence(),
        node.journal.findLatestCertifiedSnapshot(lane0).orElseThrow().sequence());

    // Wipe Redis & recover all 2,000 reservations cleanly with exact conservation
    node.engine.simulateRedisWipe(lane0);
    node.clock.advanceSeconds(70);
    var rec = node.recover.execute(new RecoverLaneCommand(perfId, 0, "inv-pass2-b", 60));
    assertEquals(LaneLifecycleState.ACTIVE, rec.finalState());
    assertEquals(2L, rec.newEpoch());
    LaneStateSnapshot rebuilt = node.engine.snapshotLane(lane0).orElseThrow();
    assertEquals(2_000, rebuilt.reservations().size());
    CategoryBucket b = rebuilt.categoryBuckets().get(catId);
    assertEquals(3_000, b.effectiveCapacity());
    assertEquals(1_000, b.generalAvailable());
    assertEquals(2_000, b.held());
  }

  @Test
  void aud09ExclusiveRecoveryClaimAndSharedJournalLagBackpressureAcrossNonOwnerConsumer() {
    Instant t0 = Instant.parse("2026-12-10T10:00:00Z");
    // Tight maxJournalLag = 2 and NO direct lagObserver passed to ProcessHandoffHandler (simulating
    // persistence consumed by a DIFFERENT replica than the lane owner!).
    TestNode node = new TestNode(t0, 2);
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);

    node.init.execute(new InitializeInventoryCommand("init-lag", perfId, 1, Map.of(catId, 50)));
    OfferPolicy offer =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            100_000L,
            "VND",
            InventorySourceType.GENERAL,
            null,
            t0.minusSeconds(60),
            t0.plusSeconds(3600),
            t0.plusSeconds(3600),
            t0.plusSeconds(7200),
            600,
            4,
            4,
            false,
            true);
    node.policy.execute(
        new ConfigurePolicyCommand(
            "act-lag", "ACTIVATE_POLICY", perfId, campId, offer, null, null));

    // Two mutations (init=1, act=2) are in SQS FIFO but NOT yet applied to DynamoDB -> lag == 2!
    // Producer MUST backpressure with OVERLOADED_RETRYABLE!
    InventoryDomainException overloaded =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        UUID.randomUUID(),
                        campId,
                        perfId,
                        "lag-blocked",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        t0.plusSeconds(600),
                        null,
                        null)));
    assertEquals(InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE, overloaded.code());

    // Now a DIFFERENT non-owner consumer (lagObserver == null) drains DynamoDB journal!
    node.drainAll();
    // Advance > 50ms cooldown so producer refreshes durable checkpoint from DynamoDB
    node.clock.advanceSeconds(1);
    var res =
        node.reserve.execute(
            new ReserveInventoryCommand(
                UUID.randomUUID(),
                campId,
                perfId,
                "lag-recovered",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(600),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, res.outcome());

    // Exclusive recovery ownership claim (AUD-09): Replica B claims FENCING -> SEALING, then
    // Replica C concurrently attempting recovery BEFORE Replica B's recovery lease expires MUST
    // fail!
    var curLease = node.journal.findLeaseFresh(lane0).orElseThrow();
    assertTrue(
        node.journal.transitionLaneState(
            lane0,
            curLease.epoch(),
            curLease.version(),
            LaneLifecycleState.ACTIVE,
            LaneLifecycleState.FENCING,
            node.clock.instant()));
    node.clock.advanceSeconds(70);
    var fencedLease = node.journal.findLeaseFresh(lane0).orElseThrow();
    assertTrue(
        node.journal.claimOrAdvanceRecoveryState(
            lane0,
            fencedLease.epoch(),
            fencedLease.version(),
            LaneLifecycleState.FENCING,
            LaneLifecycleState.SEALING,
            "inv-replica-b",
            "http://replica-b:8083",
            node.clock.instant(),
            30));

    // Concurrent Replica C trying to recover while Replica B owns SEALING must be rejected
    InventoryDomainException peerConflict =
        assertThrows(
            InventoryDomainException.class,
            () -> node.recover.execute(new RecoverLaneCommand(perfId, 0, "inv-replica-c", 60)));
    assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, peerConflict.code());

    // Replica B completes recovery cleanly to epoch 2
    var recOk = node.recover.execute(new RecoverLaneCommand(perfId, 0, "inv-replica-b", 60));
    assertEquals(LaneLifecycleState.ACTIVE, recOk.finalState());
    assertEquals(2L, recOk.newEpoch());
  }

  @Test
  void aud11ServerAuthoritativePermitsAndRestrictedCampaignGroupAndLeaseIsolation() {
    Instant t0 = Instant.parse("2026-12-10T10:00:00Z");
    TestNode node = new TestNode(t0, 500);
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID otherCampId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID vipGroup = UUID.randomUUID();
    UUID otherGroup = UUID.randomUUID();
    UUID eligibleCustomer = UUID.randomUUID();
    UUID attackerCustomer = UUID.randomUUID();

    node.init.execute(new InitializeInventoryCommand("init-sec", perfId, 1, Map.of(catId, 20)));
    OfferPolicy restrictedControlledOffer =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            500_000L,
            "VND",
            InventorySourceType.GENERAL,
            20,
            t0.minusSeconds(60),
            t0.plusSeconds(3600),
            t0.plusSeconds(3600),
            t0.plusSeconds(7200),
            600,
            4,
            4,
            true,
            true,
            "RESTRICTED",
            Set.of(vipGroup),
            null);
    node.policy.execute(
        new ConfigurePolicyCommand(
            "act-sec", "ACTIVATE_POLICY", perfId, campId, restrictedControlledOffer, null, 20));

    // Install server-authoritative permit bound to eligibleCustomer + campId + t0+120s
    String permitKey = "grant-vip-1:gen-1";
    node.binding.execute(
        new ManageGrantBindingCommand(
            "bind-vip-1",
            perfId,
            0,
            false,
            permitKey,
            eligibleCustomer,
            campId,
            t0.plusSeconds(120)));

    // 1. Cross-campaign lease token (cid != campId) rejected
    AuthenticatedCaller crossCampCaller =
        new AuthenticatedCaller(
            eligibleCustomer,
            Set.of("CUSTOMER"),
            t0.plusSeconds(300),
            Set.of(vipGroup.toString()),
            otherCampId,
            "reserve:write");
    InventoryDomainException crossCampEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        eligibleCustomer,
                        campId,
                        perfId,
                        "sec-cross-camp",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        null,
                        permitKey,
                        null,
                        crossCampCaller,
                        null)));
    assertEquals(InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE, crossCampEx.code());

    // 2. Caller missing VIP group rejected on RESTRICTED campaign
    AuthenticatedCaller wrongGroupCaller =
        new AuthenticatedCaller(
            eligibleCustomer,
            Set.of("CUSTOMER"),
            t0.plusSeconds(300),
            Set.of(otherGroup.toString()),
            campId,
            "reserve:write");
    InventoryDomainException ineligibleEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        eligibleCustomer,
                        campId,
                        perfId,
                        "sec-no-group",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        null,
                        permitKey,
                        null,
                        wrongGroupCaller,
                        null)));
    assertEquals(InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE, ineligibleEx.code());

    // 3. Stolen permit used by different customer rejected (even with VIP group!)
    AuthenticatedCaller attackerCaller =
        new AuthenticatedCaller(
            attackerCustomer,
            Set.of("CUSTOMER"),
            t0.plusSeconds(300),
            Set.of(vipGroup.toString()),
            campId,
            "reserve:write");
    InventoryDomainException stolenPermitEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        attackerCustomer,
                        campId,
                        perfId,
                        "sec-stolen-permit",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        null,
                        permitKey,
                        null,
                        attackerCaller,
                        null)));
    assertEquals(InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, stolenPermitEx.code());

    // 4. Forged unbound permit rejected even if client tries to pass future permitExpiresAt
    AuthenticatedCaller validVipCaller =
        new AuthenticatedCaller(
            eligibleCustomer,
            Set.of("CUSTOMER"),
            t0.plusSeconds(300),
            Set.of(vipGroup.toString()),
            campId,
            "reserve:write");
    InventoryDomainException forgedPermitEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        eligibleCustomer,
                        campId,
                        perfId,
                        "sec-forged",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        null,
                        "forged-permit-999",
                        t0.plusSeconds(3600),
                        validVipCaller,
                        null)));
    assertEquals(InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, forgedPermitEx.code());

    // 5. Expired server-authoritative permit rejected even when client omits or extends expiry
    String expiringPermit = "grant-expiring:gen-1";
    node.binding.execute(
        new ManageGrantBindingCommand(
            "bind-exp",
            perfId,
            0,
            false,
            expiringPermit,
            eligibleCustomer,
            campId,
            t0.minusSeconds(1)));
    InventoryDomainException expiredPermitEx =
        assertThrows(
            InventoryDomainException.class,
            () ->
                node.reserve.execute(
                    new ReserveInventoryCommand(
                        eligibleCustomer,
                        campId,
                        perfId,
                        "sec-expired",
                        List.of(new RequestedItem(offerId, 1L, 1)),
                        null,
                        expiringPermit,
                        t0.plusSeconds(3600),
                        validVipCaller,
                        null)));
    assertEquals(InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, expiredPermitEx.code());

    // 6. Legitimate eligible caller with server-bound permit succeeds with null client deadlines!
    var ok =
        node.reserve.execute(
            new ReserveInventoryCommand(
                eligibleCustomer,
                campId,
                perfId,
                "sec-valid",
                List.of(new RequestedItem(offerId, 1L, 2)),
                null,
                permitKey,
                null,
                validVipCaller,
                null));
    assertEquals(ReserveOutcome.HELD, ok.outcome());
  }

  @Test
  void
      aud12RejectsFabricatedDefaultsAndConservesStockAcrossAllocationIncreasesDecreasesAndRecovery() {
    Instant t0 = Instant.parse("2026-12-10T10:00:00Z");
    TestNode node = new TestNode(t0, 500);
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);

    // Initialize performance WITH authoritative cutoffs via SQS command
    String initMsg =
        "{\"commandType\":\"InitializeInventory\",\"operationId\":\"init-aud12\",\"payload\":{"
            + "\"performanceId\":\""
            + perfId
            + "\",\"laneCount\":1,\"lastSellableAt\":\""
            + t0.plusSeconds(3600)
            + "\",\"checkInClosesAt\":\""
            + t0.plusSeconds(7200)
            + "\",\"configuredCapacityByCategory\":{\""
            + catId
            + "\":50}}}";
    assertTrue(node.workers.dispatchPeerCommand(initMsg));
    assertTrue(node.journal.findPerformanceCutoffs(perfId).isPresent());

    // Malformed campaign offer missing priceMinorUnits/currency/checkoutDurationSeconds must FAIL
    // (zero fabricated defaults!)
    String missingPriceMsg =
        "{\"commandType\":\"PrepareCampaignAllocation\",\"operationId\":\"bad-offer-1\",\"payload\":{"
            + "\"campaignId\":\""
            + campId
            + "\",\"revision\":1,\"offers\":[{\"offerId\":\""
            + offerId
            + "\",\"performanceId\":\""
            + perfId
            + "\",\"categoryId\":\""
            + catId
            + "\",\"sourceType\":\"DEDICATED\",\"startsAt\":\""
            + t0.minusSeconds(60)
            + "\",\"endsAt\":\""
            + t0.plusSeconds(1800)
            + "\"}]}}";
    assertFalse(node.workers.dispatchPeerCommand(missingPriceMsg));

    // Valid DEDICATED offer: allocate 30, cap 30 (cutoffs resolved from InitializeInventory
    // record!)
    String prepareMsg =
        "{\"commandType\":\"PrepareCampaignAllocation\",\"operationId\":\"prep-aud12-1\",\"payload\":{"
            + "\"campaignId\":\""
            + campId
            + "\",\"revision\":1,\"visibility\":\"PUBLIC\",\"offers\":[{\"offerId\":\""
            + offerId
            + "\",\"performanceId\":\""
            + perfId
            + "\",\"categoryId\":\""
            + catId
            + "\",\"offerVersion\":1,\"priceMinorUnits\":250000,\"currency\":\"VND\","
            + "\"sourceType\":\"DEDICATED\",\"requestedAllocationQuantity\":30,\"quantityCap\":30,"
            + "\"startsAt\":\""
            + t0.minusSeconds(60)
            + "\",\"endsAt\":\""
            + t0.plusSeconds(1800)
            + "\",\"checkoutDurationSeconds\":600,\"customerLimit\":4,\"requiresPermit\":false}]}}";
    assertTrue(node.workers.dispatchPeerCommand(prepareMsg));

    CategoryBucket b1 = node.engine.snapshotLane(lane0).orElseThrow().categoryBuckets().get(catId);
    assertEquals(20, b1.generalAvailable());
    assertEquals(30, b1.dedicatedAvailableByOffer().get(offerId));

    // Reserve 5 tickets -> dedicated=25, held=5, remainingQuota=25
    var r1 =
        node.reserve.execute(
            new ReserveInventoryCommand(
                UUID.randomUUID(),
                campId,
                perfId,
                "aud12-res-1",
                List.of(new RequestedItem(offerId, 1L, 4)),
                t0.plusSeconds(600),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, r1.outcome());
    var r2 =
        node.reserve.execute(
            new ReserveInventoryCommand(
                UUID.randomUUID(),
                campId,
                perfId,
                "aud12-res-2",
                List.of(new RequestedItem(offerId, 1L, 1)),
                t0.plusSeconds(600),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, r2.outcome());

    // AdjustCampaignAllocation DECREASING allocation 30 -> 15 and cap 30 -> 15 (delta = -15):
    // must return 15 from dedicated (25 -> 10) to general (20 -> 35), quota (25 -> 10), conserved!
    String decreaseMsg =
        "{\"commandType\":\"AdjustCampaignAllocation\",\"operationId\":\"adj-aud12-dec\",\"payload\":{"
            + "\"campaignId\":\""
            + campId
            + "\",\"revision\":2,\"visibility\":\"PUBLIC\",\"offers\":[{\"offerId\":\""
            + offerId
            + "\",\"performanceId\":\""
            + perfId
            + "\",\"categoryId\":\""
            + catId
            + "\",\"offerVersion\":2,\"priceMinorUnits\":250000,\"currency\":\"VND\","
            + "\"sourceType\":\"DEDICATED\",\"requestedAllocationQuantity\":15,\"quantityCap\":15,"
            + "\"startsAt\":\""
            + t0.minusSeconds(60)
            + "\",\"endsAt\":\""
            + t0.plusSeconds(1800)
            + "\",\"checkoutDurationSeconds\":600,\"customerLimit\":4,\"requiresPermit\":false}]}}";
    assertTrue(node.workers.dispatchPeerCommand(decreaseMsg));

    LaneStateSnapshot afterDec = node.engine.snapshotLane(lane0).orElseThrow();
    CategoryBucket bDec = afterDec.categoryBuckets().get(catId);
    assertEquals(50, bDec.effectiveCapacity());
    assertEquals(35, bDec.generalAvailable());
    assertEquals(10, bDec.dedicatedAvailableByOffer().get(offerId));
    assertEquals(5, bDec.held());
    assertEquals(10, afterDec.remainingQuotaByOffer().get(offerId));

    // Attempting to reduce quantityCap below already-consumed 5 (to 3) MUST fail!
    String overReduceCapMsg =
        "{\"commandType\":\"AdjustCampaignAllocation\",\"operationId\":\"adj-aud12-badcap\",\"payload\":{"
            + "\"campaignId\":\""
            + campId
            + "\",\"revision\":3,\"visibility\":\"PUBLIC\",\"offers\":[{\"offerId\":\""
            + offerId
            + "\",\"performanceId\":\""
            + perfId
            + "\",\"categoryId\":\""
            + catId
            + "\",\"offerVersion\":3,\"priceMinorUnits\":250000,\"currency\":\"VND\","
            + "\"sourceType\":\"DEDICATED\",\"requestedAllocationQuantity\":15,\"quantityCap\":3,"
            + "\"startsAt\":\""
            + t0.minusSeconds(60)
            + "\",\"endsAt\":\""
            + t0.plusSeconds(1800)
            + "\",\"checkoutDurationSeconds\":600,\"customerLimit\":4,\"requiresPermit\":false}]}}";
    assertFalse(node.workers.dispatchPeerCommand(overReduceCapMsg));

    // Crash Redis & recover from DynamoDB journal -> exact conservation & delta replay must match!
    node.drainAll();
    node.engine.simulateRedisWipe(lane0);
    node.clock.advanceSeconds(70);
    var rec = node.recover.execute(new RecoverLaneCommand(perfId, 0, "inv-pass2-a", 60));
    assertEquals(LaneLifecycleState.ACTIVE, rec.finalState());

    LaneStateSnapshot rebuilt = node.engine.snapshotLane(lane0).orElseThrow();
    CategoryBucket bRec = rebuilt.categoryBuckets().get(catId);
    assertEquals(50, bRec.effectiveCapacity());
    assertEquals(35, bRec.generalAvailable());
    assertEquals(10, bRec.dedicatedAvailableByOffer().get(offerId));
    assertEquals(5, bRec.held());
    assertEquals(10, rebuilt.remainingQuotaByOffer().get(offerId));

    // Post-recovery increase 15 -> 25 (delta = +10) works accurately from restored alloc_target!
    String increaseAfterRecMsg =
        "{\"commandType\":\"AdjustCampaignAllocation\",\"operationId\":\"adj-aud12-inc\",\"payload\":{"
            + "\"campaignId\":\""
            + campId
            + "\",\"revision\":4,\"visibility\":\"PUBLIC\",\"offers\":[{\"offerId\":\""
            + offerId
            + "\",\"performanceId\":\""
            + perfId
            + "\",\"categoryId\":\""
            + catId
            + "\",\"offerVersion\":4,\"priceMinorUnits\":250000,\"currency\":\"VND\","
            + "\"sourceType\":\"DEDICATED\",\"requestedAllocationQuantity\":25,\"quantityCap\":25,"
            + "\"startsAt\":\""
            + t0.minusSeconds(60)
            + "\",\"endsAt\":\""
            + t0.plusSeconds(1800)
            + "\",\"checkoutDurationSeconds\":600,\"customerLimit\":4,\"requiresPermit\":false}]}}";
    assertTrue(node.workers.dispatchPeerCommand(increaseAfterRecMsg));
    LaneStateSnapshot afterInc = node.engine.snapshotLane(lane0).orElseThrow();
    CategoryBucket bInc = afterInc.categoryBuckets().get(catId);
    assertEquals(50, bInc.effectiveCapacity());
    assertEquals(25, bInc.generalAvailable());
    assertEquals(20, bInc.dedicatedAvailableByOffer().get(offerId));
    assertEquals(5, bInc.held());
    assertEquals(20, afterInc.remainingQuotaByOffer().get(offerId));
  }
}
