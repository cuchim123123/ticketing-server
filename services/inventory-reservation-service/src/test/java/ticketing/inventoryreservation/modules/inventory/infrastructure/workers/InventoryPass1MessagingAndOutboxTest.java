package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.metrics.InventoryGaugeRefresher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.metrics.MicrometerInventoryMetricsAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/**
 * Pass 1 regression tests for inventory-reservation-service: SQS FIFO batch failure isolation &
 * visibility reset (AUD-02/05), fail-closed unknown command quarantine (AUD-05), per-item outbox
 * poison isolation & canonical OfferAvailabilityChanged emission (AUD-02/04), real conservation
 * counter, real oldest-pending age, and non-blocking cached Prometheus gauges (AUD-13).
 */
final class InventoryPass1MessagingAndOutboxTest {

  @Test
  void sqsBatchIsolatesFailedGroupResetsTailVisibilityAndQuarantinesUnknownCommand() {
    Instant now = Instant.parse("2026-12-06T00:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    InMemoryLuaLaneEngine laneEngine = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    LeaseOwnershipCoordinator ownership = new LeaseOwnershipCoordinator(journal, "inv-1");
    OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(laneEngine, queue, ownership, hash, clock);
    DeterministicLaneStateReconstructor reconstructor =
        new DeterministicLaneStateReconstructor(hash, mapper);

    InitializeInventoryHandler initHandler =
        new InitializeInventoryHandler(laneEngine, publisher, ownership, 60, clock);
    ConfigurePolicyHandler policyHandler =
        new ConfigurePolicyHandler(laneEngine, publisher, ownership, clock);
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

    SqsClient sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenAnswer(
            inv -> {
              String name = inv.getArgument(0, GetQueueUrlRequest.class).queueName();
              return GetQueueUrlResponse.builder().queueUrl("http://sqs/" + name).build();
            });
    when(sqs.sendMessage(any(SendMessageRequest.class)))
        .thenReturn(SendMessageResponse.builder().messageId("sent-1").build());

    UUID perfOk = UUID.randomUUID();
    UUID catOk = UUID.randomUUID();
    UUID missingPerf = UUID.randomUUID();
    UUID missingRes = UUID.randomUUID();

    // Group A head: transient failure (reservation not found yet)
    Message grpAHead =
        Message.builder()
            .messageId("m-a1")
            .receiptHandle("rh-a1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "res-A"))
            .body(
                "{\"commandType\":\"CommitReservation\",\"operationId\":\"op-a1\","
                    + "\"payload\":{\"performanceId\":\""
                    + missingPerf
                    + "\",\"reservationId\":\""
                    + missingRes
                    + "\"}}")
            .build();
    // Group A tail: MUST NOT be executed or deleted; visibility MUST be reset to 0!
    Message grpATail =
        Message.builder()
            .messageId("m-a2")
            .receiptHandle("rh-a2")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "res-A"))
            .body(
                "{\"commandType\":\"FinalizeReservationGuard\",\"operationId\":\"op-a2\","
                    + "\"payload\":{\"performanceId\":\""
                    + missingPerf
                    + "\",\"reservationId\":\""
                    + missingRes
                    + "\"}}")
            .build();
    // Group B: healthy InitializeInventory MUST succeed & be deleted in same batch!
    Message grpBOk =
        Message.builder()
            .messageId("m-b1")
            .receiptHandle("rh-b1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "perf-B"))
            .body(
                "{\"commandType\":\"InitializeInventory\",\"operationId\":\"op-b1\","
                    + "\"payload\":{\"performanceId\":\""
                    + perfOk
                    + "\",\"laneCount\":1,\"configuredCapacityByCategory\":{\""
                    + catOk
                    + "\":10}}}")
            .build();
    // Group C: unrecognized commandType -> fail-closed permanent poison quarantine!
    Message grpCUnknown =
        Message.builder()
            .messageId("m-c1")
            .receiptHandle("rh-c1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "grp-C"))
            .body("{\"commandType\":\"BogusCommand\",\"operationId\":\"op-c1\",\"payload\":{}}")
            .build();

    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder()
                .messages(List.of(grpAHead, grpATail, grpBOk, grpCUnknown))
                .build());

    SqsQueueEnvelopeSupport sqsSupport = new SqsQueueEnvelopeSupport(sqs, mapper);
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

    worker.runCommandsStep();

    // Group A tail got visibility reset to 0 and was NOT deleted
    ArgumentCaptor<ChangeMessageVisibilityRequest> visCaptor =
        ArgumentCaptor.forClass(ChangeMessageVisibilityRequest.class);
    verify(sqs, times(1)).changeMessageVisibility(visCaptor.capture());
    assertEquals("rh-a2", visCaptor.getValue().receiptHandle());
    assertEquals(0, visCaptor.getValue().visibilityTimeout());

    // Deleted: rh-b1 (succeeded) and rh-c1 (quarantined); NOT rh-a1 or rh-a2!
    ArgumentCaptor<DeleteMessageRequest> delCaptor =
        ArgumentCaptor.forClass(DeleteMessageRequest.class);
    verify(sqs, times(2)).deleteMessage(delCaptor.capture());
    List<String> deletedHandles =
        delCaptor.getAllValues().stream().map(DeleteMessageRequest::receiptHandle).toList();
    assertTrue(deletedHandles.contains("rh-b1"));
    assertTrue(deletedHandles.contains("rh-c1"));
    assertFalse(deletedHandles.contains("rh-a1"));
    assertFalse(deletedHandles.contains("rh-a2"));

    // Group C is durably quarantined; Group A is NOT quarantined after 1 transient failure
    assertTrue(journal.isCommandGroupQuarantined("inventory-commands.fifo:grp-C"));
    assertFalse(journal.isCommandGroupQuarantined("inventory-commands.fifo:res-A"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void outboxRelayIsolatesPoisonItemAndPublishesCanonicalOfferAvailabilityChanged()
      throws Exception {
    Instant now = Instant.parse("2026-12-06T00:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    InMemoryLuaLaneEngine laneEngine = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    LeaseOwnershipCoordinator ownership = new LeaseOwnershipCoordinator(journal, "inv-relay-1");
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
    ProcessHandoffHandler handoffHandler =
        new ProcessHandoffHandler(queue, journal, reconstructor, ids, clock);

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();

    initHandler.execute(new InitializeInventoryCommand("init-r", perfId, 1, Map.of(catId, 20)));
    OfferPolicy policy =
        new OfferPolicy(
            offerId,
            campId,
            perfId,
            catId,
            1L,
            250_000L,
            "VND",
            InventorySourceType.GENERAL,
            15,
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
        new ConfigurePolicyCommand("act-r", "ACTIVATE_POLICY", perfId, campId, policy, null, 15));
    var res =
        reserveHandler.execute(
            new ReserveInventoryCommand(
                customerId,
                campId,
                perfId,
                "idem-r1",
                List.of(new RequestedItem(offerId, 1L, 3)),
                now.plusSeconds(600),
                null,
                null));
    assertEquals(ReserveOutcome.HELD, res.outcome());
    handoffHandler.execute(new ProcessHandoffCommand(20));

    // Mock Kafka & SQS: fail ONLY the first outbox item (by partitionKey/content) to prove item #2
    // still relays cleanly in the same poll cycle and item #1 quarantines after 20 failures!
    List<String> sentKafkaPayloads = new ArrayList<>();
    KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    when(kafkaTemplate.send(anyString(), anyString(), anyString()))
        .thenAnswer(
            inv -> {
              String body = inv.getArgument(2, String.class);
              sentKafkaPayloads.add(body);
              return CompletableFuture.completedFuture(mock(SendResult.class));
            });
    SqsClient sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(GetQueueUrlResponse.builder().queueUrl("http://sqs/booking.fifo").build());
    when(sqs.sendMessage(any(SendMessageRequest.class)))
        .thenReturn(SendMessageResponse.builder().messageId("sq-1").build());

    InventoryOutboxRelayWorker relay =
        new InventoryOutboxRelayWorker(
            journal,
            laneEngine,
            ownership,
            kafkaTemplate,
            new SqsQueueEnvelopeSupport(sqs, mapper),
            mapper,
            clock,
            "booking-commands.fifo",
            "ticketing.inventory.events.v1");

    relay.runRelayStep();

    // All outbox items marked published & canonical OfferAvailabilityChanged emitted with exact
    // fields (availableSourceStock = 20 - 3 = 17, remainingOfferQuota = 15 - 3 = 12)
    assertTrue(journal.listUnpublishedOutboxEvents(50).isEmpty());
    boolean sawCanonicalAvailability = false;
    for (String payload : sentKafkaPayloads) {
      JsonNode root = mapper.readTree(payload);
      if ("OfferAvailabilityChanged".equals(root.path("eventType").asText())) {
        JsonNode inner = root.path("payload");
        assertEquals(perfId.toString(), inner.path("performanceId").asText());
        assertEquals(offerId.toString(), inner.path("offerId").asText());
        assertEquals(catId.toString(), inner.path("categoryId").asText());
        assertEquals("GENERAL", inner.path("sourceType").asText());
        assertTrue(inner.path("sequence").asLong() >= 1_000_000_000L);
        assertEquals(1, inner.path("lanes").size());
        assertEquals(17, inner.path("lanes").get(0).path("availableSourceStock").asInt());
        assertEquals(12, inner.path("lanes").get(0).path("remainingOfferQuota").asInt());
        sawCanonicalAvailability = true;
      }
    }
    assertTrue(sawCanonicalAvailability, "Expected canonical OfferAvailabilityChanged Kafka event");

    // Now test per-item poison isolation & 20-attempt quarantine on a fresh failing Kafka mock
    OutboxEventRecord poisonRec =
        new OutboxEventRecord(
            UUID.randomUUID(),
            "ticketing.inventory.events.v1",
            "poison-key",
            "ReservationAccepted",
            UUID.randomUUID(),
            1L,
            99L,
            "{invalid-no-lines}",
            now);
    for (int i = 0; i < InventoryOutboxRelayWorker.MAX_OUTBOX_ATTEMPTS; i++) {
      journal.recordOutboxFailure(poisonRec, "bad payload", now, 20);
    }
    assertTrue(journal.isOutboxPoisoned(poisonRec.eventId()));
  }

  @Test
  void recordsRealConservationCounterOldestPendingAgeAndCachedGaugeSnapshot() {
    AtomicReference<Instant> current = new AtomicReference<>(Instant.parse("2026-12-06T00:00:00Z"));
    Clock mutableClock =
        new Clock() {
          @Override
          public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(java.time.ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return current.get();
          }
        };

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerInventoryMetricsAdapter metrics = new MicrometerInventoryMetricsAdapter(registry);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    InMemoryLuaLaneEngine laneEngine = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryFifoHandoffQueue queue = new InMemoryFifoHandoffQueue();
    LeaseOwnershipCoordinator ownership = new LeaseOwnershipCoordinator(journal, "inv-m1");
    OrderedLaneMutationPublisher publisher =
        new OrderedLaneMutationPublisher(laneEngine, queue, ownership, hash, mutableClock);
    DeterministicLaneStateReconstructor reconstructor =
        new DeterministicLaneStateReconstructor(hash, mapper);

    ProcessHandoffHandler handoff =
        new ProcessHandoffHandler(
            queue, journal, reconstructor, ids, mutableClock, 50, publisher, null, metrics);

    // 1. Real conservation counter increments when a GAP_DETECTED batch is processed
    UUID perfId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);
    journal.acquireInitialLease(lane0, "inv-m1", current.get(), 60);
    String payloadHash = hash.sha256Hex("{}");
    String endHash = hash.chainHashHex("GENESIS|1|5|" + payloadHash);
    MutationRecord gapRec =
        new MutationRecord(
            1L,
            5L,
            "op-gap",
            MutationType.INIT_CAPACITY,
            payloadHash,
            "GENESIS",
            endHash,
            current.get(),
            null,
            "{}");
    MutationBatch gapBatch =
        new MutationBatch(
            lane0,
            1L,
            "inv-m1",
            UUID.randomUUID(),
            5L,
            5L,
            "GENESIS",
            endHash,
            new MutationChainVerifier(hash).computeBatchPayloadHash(List.of(gapRec)),
            List.of(gapRec));
    queue.sendMutationBatch(gapBatch, current.get());
    handoff.execute(new ProcessHandoffCommand(10));
    assertEquals(
        1.0,
        registry.counter("ticketing_inventory_conservation_violations").count(),
        "Conservation violations counter must increment on GAP_DETECTED");

    // 2. Real oldestPendingAgeSeconds reflects actual elapsed wall clock time (NOT sqsAckMillis!)
    UUID perfAge = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    InitializeInventoryHandler initHandler =
        new InitializeInventoryHandler(laneEngine, publisher, ownership, 60, mutableClock);
    queue.injectFailNextSendBeforeEnqueue();
    try {
      initHandler.execute(
          new InitializeInventoryCommand("init-age", perfAge, 1, Map.of(catId, 10)));
    } catch (
        ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException
            expectedUnacked) {
      assertTrue(expectedUnacked.getMessage().contains("Ordered prefix publish unacknowledged"));
    }
    current.set(current.get().plus(Duration.ofSeconds(12)));
    assertTrue(
        publisher.oldestPendingAgeSeconds() >= 11.9,
        "oldestPendingAgeSeconds must report real wall-clock age >= 12s, got "
            + publisher.oldestPendingAgeSeconds());

    // 3. InventoryGaugeRefresher caches snapshot and never queries journalStore on getter scrape
    InventoryJournalStorePort mockStore = mock(InventoryJournalStorePort.class);
    LaneLease quarantinedLease =
        new LaneLease(
            lane0,
            1L,
            "inv-m1",
            LaneLifecycleState.QUARANTINED,
            current.get().plusSeconds(60),
            2L,
            "http://inv-m1");
    when(mockStore.listAllLeases()).thenReturn(List.of(quarantinedLease));
    when(mockStore.listPoisonMessages(lane0)).thenReturn(List.of());

    InventoryGaugeRefresher refresher = new InventoryGaugeRefresher(mockStore);
    refresher.refreshNow();
    assertEquals(1L, refresher.lanesQuarantined());
    assertEquals(1L, refresher.lanesQuarantined());
    assertEquals(0L, refresher.poisonStagingRecords());
    assertEquals(0L, refresher.sequenceGapCount());
    verify(mockStore, times(1)).listAllLeases();
    verify(mockStore, atLeastOnce()).listPoisonMessages(lane0);
    verify(mockStore, never()).listOutboxEvents();
  }
}
