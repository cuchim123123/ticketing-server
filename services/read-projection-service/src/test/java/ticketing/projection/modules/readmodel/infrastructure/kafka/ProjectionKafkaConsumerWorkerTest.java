package ticketing.projection.modules.readmodel.infrastructure.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.infrastructure.realtime.InProcessRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.InMemoryGenerationProjectionStore;

final class ProjectionKafkaConsumerWorkerTest {

  @Test
  void unwrapsDebeziumEventRouterConnectEnvelopeAndPublishesSseFrame() {
    ObjectMapper mapper = new ObjectMapper();
    Clock clock = Clock.fixed(Instant.parse("2026-12-06T05:00:00Z"), ZoneOffset.UTC);
    var store = new InMemoryGenerationProjectionStore();
    var snapshots = new GenerationFencedPublicSnapshotStore();
    var broker = new InProcessRealtimeBroker();

    var worker =
        new ProjectionKafkaConsumerWorker(
            false,
            "127.0.0.1:9092",
            "test-group",
            new ApplyCatalogEventHandler(store, clock),
            new ApplyCampaignEventHandler(store, snapshots, clock),
            new ApplyAvailabilitySnapshotHandler(
                store, snapshots, new OfferAvailabilityPolicy(), clock),
            new ApplyBookingEventHandler(store, broker, clock),
            mapper);

    UUID bookingId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    List<BookingStreamEvent> frames = new ArrayList<>();
    broker.subscribe(bookingId, frames::add);

    // Debezium Connect JsonConverter + Outbox EventRouter emits {"schema":..., "payload":"{...}"}
    // with event id & eventType in Kafka headers.
    String innerJson =
        "{\"bookingId\":\""
            + bookingId
            + "\",\"customerId\":\""
            + customerId
            + "\",\"bookingStatus\":\"CONFIRMED\",\"paymentStatus\":\"COLLECTED\","
            + "\"fulfillmentStatus\":\"AVAILABLE\",\"sourceVersion\":42}";
    String debeziumEnvelope =
        "{\"schema\":{\"type\":\"string\",\"optional\":true},\"payload\":"
            + mapper.valueToTree(innerJson)
            + "}";

    ConsumerRecord<String, String> record =
        new ConsumerRecord<>(
            "ticketing.booking.events.v1", 0, 1L, bookingId.toString(), debeziumEnvelope);
    record
        .headers()
        .add(new RecordHeader("id", eventId.toString().getBytes(StandardCharsets.UTF_8)));
    record
        .headers()
        .add(new RecordHeader("eventType", "BookingConfirmed".getBytes(StandardCharsets.UTF_8)));

    assertTrue(worker.processRecord(record));
    assertEquals(1, frames.size());
    assertEquals("BookingConfirmed", frames.getFirst().eventType());
    assertEquals(bookingId, frames.getFirst().bookingId());
    assertTrue(store.findBookingProjection(1L, bookingId).isPresent());
    assertEquals(
        "CONFIRMED", store.findBookingProjection(1L, bookingId).orElseThrow().bookingStatus());
  }

  @Test
  void unwrapsDebeziumSchemalessStringEnvelopeForCatalogProjection() {
    ObjectMapper mapper = new ObjectMapper();
    Clock clock = Clock.fixed(Instant.parse("2026-12-06T05:00:00Z"), ZoneOffset.UTC);
    var store = new InMemoryGenerationProjectionStore();
    var snapshots = new GenerationFencedPublicSnapshotStore();
    var broker = new InProcessRealtimeBroker();

    var worker =
        new ProjectionKafkaConsumerWorker(
            false,
            "127.0.0.1:9092",
            "test-group",
            new ApplyCatalogEventHandler(store, clock),
            new ApplyCampaignEventHandler(store, snapshots, clock),
            new ApplyAvailabilitySnapshotHandler(
                store, snapshots, new OfferAvailabilityPolicy(), clock),
            new ApplyBookingEventHandler(store, broker, clock),
            mapper);

    UUID eventId = UUID.randomUUID();
    String innerCatalog =
        "{\"eventId\":\""
            + eventId
            + "\",\"slug\":\"cdc-concert\",\"title\":\"CDC Concert\",\"status\":\"PUBLISHED\",\"sourceVersion\":2}";
    String schemalessString = mapper.valueToTree(innerCatalog).toString();

    ConsumerRecord<String, String> record =
        new ConsumerRecord<>(
            "ticketing.catalog.events.v1", 0, 2L, eventId.toString(), schemalessString);
    record
        .headers()
        .add(new RecordHeader("id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)));

    assertTrue(worker.processRecord(record));
    assertTrue(store.listPublicEvents(1L).stream().anyMatch(e -> e.eventId().equals(eventId)));

    // CampaignActivated sharing the SAME domain concert eventId in payload must use Debezium's
    // unique Kafka "id" header for deduplication — NOT payload.eventId — and publish S3 snapshot!
    UUID campaignId = UUID.randomUUID();
    String innerCampaign =
        "{\"campaignId\":\""
            + campaignId
            + "\",\"eventId\":\""
            + eventId
            + "\",\"name\":\"General Sale\",\"visibility\":\"PUBLIC\",\"revision\":3,\"status\":\"ACTIVE\"}";
    String campEnvelope =
        "{\"schema\":{\"type\":\"string\",\"optional\":true},\"payload\":"
            + mapper.valueToTree(innerCampaign)
            + "}";
    ConsumerRecord<String, String> campRecord =
        new ConsumerRecord<>(
            "ticketing.campaign.events.v1", 0, 3L, campaignId.toString(), campEnvelope);
    campRecord
        .headers()
        .add(new RecordHeader("id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)));
    campRecord
        .headers()
        .add(new RecordHeader("eventType", "CampaignActivated".getBytes(StandardCharsets.UTF_8)));

    assertTrue(worker.processRecord(campRecord));
    assertTrue(
        store.listPublicCampaigns(1L).stream().anyMatch(c -> c.campaignId().equals(campaignId)));
    assertTrue(snapshots.findSnapshot("campaign:" + campaignId).isPresent());
  }
}
