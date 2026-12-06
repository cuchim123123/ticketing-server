package ticketing.projection.modules.readmodel.infrastructure.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.domain.valueobjects.PublicSnapshotDocument;
import ticketing.projection.modules.readmodel.infrastructure.metrics.MicrometerProjectionMetricsAdapter;
import ticketing.projection.modules.readmodel.infrastructure.realtime.InProcessRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.InMemoryGenerationProjectionStore;
import ticketing.projection.modules.readmodel.infrastructure.workers.ProjectionPublicationRelayWorker;

/**
 * Pass 1 regression tests for read-projection-service: atomic outbox staging & durable privacy
 * purge recovery on S3/Redis failure (AUD-03), canonical booking vs entitlement topic ownership and
 * strict contract validation to DLT (AUD-04), and real privacy-purge & projection-lag metrics
 * (AUD-13).
 */
final class ProjectionPass1ContractAndOutboxTest {

  @Test
  void s3PurgeFailureStagesDurableOutboxTaskIncrementsMetricAndRecoversViaRelayWorker() {
    Instant now = Instant.parse("2026-12-06T06:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerProjectionMetricsAdapter metrics = new MicrometerProjectionMetricsAdapter(registry);
    InMemoryGenerationProjectionStore store = new InMemoryGenerationProjectionStore();
    GenerationFencedPublicSnapshotStore delegate = new GenerationFencedPublicSnapshotStore();
    InProcessRealtimeBroker broker = new InProcessRealtimeBroker();

    AtomicBoolean failPurge = new AtomicBoolean(true);
    PublicSnapshotStorePort flakySnapshotStore =
        new PublicSnapshotStorePort() {
          @Override
          public boolean publishWithGenerationFence(
              String key, long generation, String payloadJson, Instant updatedAt) {
            return delegate.publishWithGenerationFence(key, generation, payloadJson, updatedAt);
          }

          @Override
          public boolean purgeWithPrivacyTombstone(String key, long generation, Instant purgedAt) {
            if (failPurge.get()) {
              throw new IllegalStateException("Simulated S3 outage during privacy purge");
            }
            return delegate.purgeWithPrivacyTombstone(key, generation, purgedAt);
          }

          @Override
          public Optional<PublicSnapshotDocument> findSnapshot(String key) {
            return delegate.findSnapshot(key);
          }
        };

    ApplyCampaignEventHandler handler =
        new ApplyCampaignEventHandler(store, flakySnapshotStore, metrics, clock);

    UUID campId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    // 1. Publish PUBLIC revision 1
    handler.handle(
        new ApplyCampaignEventCommand(
            UUID.randomUUID(), campId, eventId, "Drop", "PUBLIC", "ACTIVE", 1L));
    assertTrue(delegate.findSnapshot("campaign:" + campId).isPresent());
    assertFalse(delegate.findSnapshot("campaign:" + campId).orElseThrow().purged());

    // 2. Transition PUBLIC -> RESTRICTED revision 2 while S3 is down!
    var result =
        handler.handle(
            new ApplyCampaignEventCommand(
                UUID.randomUUID(), campId, eventId, "VIP Only", "RESTRICTED", "ACTIVE", 2L));
    assertTrue(result.applied());
    assertTrue(result.privacyPurged());
    assertEquals(2L, store.findPrivacyTombstoneRevision(campId).orElseThrow());
    assertEquals(
        1.0,
        registry.counter("ticketing_projection_privacy_purge_failures").count(),
        "S3 purge failure must increment ticketing_projection_privacy_purge_failures");
    assertEquals(
        1,
        store.listPendingOutboxTasks().size(),
        "Failed S3 purge must stay PENDING in projection_outbox_tasks for retry");

    // 3. S3 recovers -> ProjectionPublicationRelayWorker completes purge idempotently!
    failPurge.set(false);
    ProjectionPublicationRelayWorker relay =
        new ProjectionPublicationRelayWorker(
            true, store, flakySnapshotStore, broker, metrics, clock);
    assertEquals(1, relay.runRelayStep());
    assertTrue(store.listPendingOutboxTasks().isEmpty());
    assertTrue(delegate.findSnapshot("campaign:" + campId).orElseThrow().purged());
  }

  @Test
  @SuppressWarnings("unchecked")
  void entitlementTopicNeverClobbersBookingViewInvalidContractsGoToDltAndLagTimerRecords() {
    Instant occurred = Instant.parse("2026-12-06T06:00:00Z");
    Instant now = Instant.parse("2026-12-06T06:00:05Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    ObjectMapper mapper = new ObjectMapper();
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerProjectionMetricsAdapter metrics = new MicrometerProjectionMetricsAdapter(registry);
    InMemoryGenerationProjectionStore store = new InMemoryGenerationProjectionStore();
    GenerationFencedPublicSnapshotStore snapshots = new GenerationFencedPublicSnapshotStore();
    InProcessRealtimeBroker broker = new InProcessRealtimeBroker();

    KafkaTemplate<String, String> dltTemplate = mock(KafkaTemplate.class);
    when(dltTemplate.send(anyString(), anyString(), anyString()))
        .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

    ProjectionKafkaConsumerWorker worker =
        new ProjectionKafkaConsumerWorker(
            false,
            "127.0.0.1:9092",
            "test-group",
            new ApplyCatalogEventHandler(store, clock),
            new ApplyCampaignEventHandler(store, snapshots, metrics, clock),
            new ApplyAvailabilitySnapshotHandler(
                store, snapshots, new OfferAvailabilityPolicy(), clock),
            new ApplyBookingEventHandler(store, broker, clock),
            store,
            metrics,
            clock,
            dltTemplate,
            mapper);

    UUID bookingId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();

    // 1. Canonical booking event establishes CONFIRMED / COLLECTED / AVAILABLE at sourceVersion=5
    String bookingJson =
        "{\"bookingId\":\""
            + bookingId
            + "\",\"customerId\":\""
            + customerId
            + "\",\"bookingStatus\":\"CONFIRMED\",\"paymentStatus\":\"COLLECTED\","
            + "\"fulfillmentStatus\":\"AVAILABLE\",\"sourceVersion\":5,"
            + "\"occurredAt\":\""
            + occurred
            + "\"}";
    ConsumerRecord<String, String> bookingRec =
        new ConsumerRecord<>(
            "ticketing.booking.events.v1", 0, 1L, bookingId.toString(), bookingJson);
    bookingRec
        .headers()
        .add(new RecordHeader("id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)));
    bookingRec
        .headers()
        .add(new RecordHeader("eventType", "BookingConfirmed".getBytes(StandardCharsets.UTF_8)));
    assertTrue(worker.processRecord(bookingRec));

    // 2. Entitlement event on ticketing.entitlement.events.v1 carrying bookingId + customerId MUST
    // NOT clobber projection_bookings or fabricate PENDING_PAYMENT!
    String entitlementJson =
        "{\"bookingId\":\""
            + bookingId
            + "\",\"customerId\":\""
            + customerId
            + "\",\"eventType\":\"EntitlementVerifiedAvailable\",\"occurredAt\":\""
            + occurred
            + "\"}";
    ConsumerRecord<String, String> entRec =
        new ConsumerRecord<>(
            "ticketing.entitlement.events.v1", 0, 2L, bookingId.toString(), entitlementJson);
    entRec
        .headers()
        .add(new RecordHeader("id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)));
    assertTrue(worker.processRecord(entRec));

    var view = store.findBookingProjection(1L, bookingId).orElseThrow();
    assertEquals("CONFIRMED", view.bookingStatus());
    assertEquals("COLLECTED", view.paymentStatus());
    assertEquals("AVAILABLE", view.fulfillmentStatus());
    assertEquals(5L, view.sourceVersion());

    // 3. Booking event missing sourceVersion / bookingStatus -> routed to DLT, never fabricated!
    String badBookingJson =
        "{\"bookingId\":\"" + bookingId + "\",\"customerId\":\"" + customerId + "\"}";
    ConsumerRecord<String, String> badRec =
        new ConsumerRecord<>(
            "ticketing.booking.events.v1", 0, 3L, bookingId.toString(), badBookingJson);
    badRec
        .headers()
        .add(new RecordHeader("id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)));
    assertTrue(worker.processRecord(badRec));

    ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
    verify(dltTemplate, times(1)).send(topicCaptor.capture(), anyString(), anyString());
    assertEquals(ProjectionKafkaConsumerWorker.DLT_TOPIC, topicCaptor.getValue());

    // 4. Real projection lag timer recorded 2 valid events (~5s each)
    assertEquals(2L, registry.timer("ticketing_projection_lag").count());
    assertTrue(
        registry.timer("ticketing_projection_lag").totalTime(java.util.concurrent.TimeUnit.SECONDS)
            >= 9.9);
  }
}
