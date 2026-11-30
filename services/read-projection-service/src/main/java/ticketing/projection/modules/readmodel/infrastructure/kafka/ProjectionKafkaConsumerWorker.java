package ticketing.projection.modules.readmodel.infrastructure.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotCommand;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.models.LaneAvailabilityInput;

/**
 * Production Kafka integration-event consumer updating MongoDB materialized views, S3/Redis
 * generation-fenced public snapshots, and Projection Redis Pub/Sub realtime SSE streams.
 */
public final class ProjectionKafkaConsumerWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(ProjectionKafkaConsumerWorker.class);

  private static final List<String> TOPICS =
      List.of(
          "ticketing.catalog.events.v1",
          "ticketing.campaign.events.v1",
          "ticketing.inventory.events.v1",
          "ticketing.booking.events.v1",
          "ticketing.entitlement.events.v1");

  private final boolean enabled;
  private final String bootstrapServers;
  private final String groupId;
  private final ApplyCatalogEventHandler catalogHandler;
  private final ApplyCampaignEventHandler campaignHandler;
  private final ApplyAvailabilitySnapshotHandler availabilityHandler;
  private final ApplyBookingEventHandler bookingHandler;
  private final ObjectMapper objectMapper;
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final ExecutorService executor =
      new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
  private volatile KafkaConsumer<String, String> consumer;

  public ProjectionKafkaConsumerWorker(
      boolean enabled,
      String bootstrapServers,
      String groupId,
      ApplyCatalogEventHandler catalogHandler,
      ApplyCampaignEventHandler campaignHandler,
      ApplyAvailabilitySnapshotHandler availabilityHandler,
      ApplyBookingEventHandler bookingHandler,
      ObjectMapper objectMapper) {
    this.enabled = enabled;
    this.bootstrapServers = Objects.requireNonNull(bootstrapServers, "bootstrapServers required");
    this.groupId = Objects.requireNonNull(groupId, "groupId required");
    this.catalogHandler = Objects.requireNonNull(catalogHandler, "catalogHandler required");
    this.campaignHandler = Objects.requireNonNull(campaignHandler, "campaignHandler required");
    this.availabilityHandler =
        Objects.requireNonNull(availabilityHandler, "availabilityHandler required");
    this.bookingHandler = Objects.requireNonNull(bookingHandler, "bookingHandler required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    running.set(true);
    executor.execute(this::consumeLoop);
    LOGGER.info("ProjectionKafkaConsumerWorker started subscribing to {}", TOPICS);
  }

  @PreDestroy
  public void stop() {
    running.set(false);
    KafkaConsumer<String, String> c = consumer;
    if (c != null) {
      c.wakeup();
    }
    executor.shutdownNow();
  }

  private void consumeLoop() {
    Map<String, Object> props = new LinkedHashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

    try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(props)) {
      this.consumer = kafkaConsumer;
      kafkaConsumer.subscribe(TOPICS);
      while (running.get()) {
        ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofMillis(500));
        if (records.isEmpty()) {
          continue;
        }
        for (ConsumerRecord<String, String> record : records) {
          processRecord(record.topic(), record.value());
        }
        kafkaConsumer.commitSync();
      }
    } catch (WakeupException ex) {
      LOGGER.debug("Projection Kafka consumer wakeup for graceful shutdown: {}", ex.getMessage());
    } catch (KafkaException ex) {
      LOGGER.warn("Projection Kafka consumer error: {}", ex.getMessage());
    }
  }

  private void processRecord(String topic, String rawValue) {
    try {
      JsonNode root = objectMapper.readTree(rawValue);
      String eventType = root.path("eventType").asText("");
      UUID eventId =
          root.hasNonNull("eventId")
              ? UUID.fromString(root.get("eventId").asText())
              : UUID.randomUUID();
      JsonNode payload = root;
      if (root.has("payloadJson") && root.get("payloadJson").isTextual()) {
        payload = objectMapper.readTree(root.get("payloadJson").asText());
      } else if (root.has("payload") && root.get("payload").isObject()) {
        payload = root.get("payload");
      }

      if ("ticketing.catalog.events.v1".equals(topic) && payload.hasNonNull("eventId")) {
        catalogHandler.handle(
            new ApplyCatalogEventCommand(
                eventId,
                UUID.fromString(payload.get("eventId").asText()),
                payload.path("slug").asText("event"),
                payload.path("title").asText("Event"),
                payload.path("status").asText("PUBLISHED"),
                payload.path("sourceVersion").asLong(1L)));
      } else if ("ticketing.campaign.events.v1".equals(topic) && payload.hasNonNull("campaignId")) {
        campaignHandler.handle(
            new ApplyCampaignEventCommand(
                eventId,
                UUID.fromString(payload.get("campaignId").asText()),
                UUID.fromString(payload.path("eventId").asText(UUID.randomUUID().toString())),
                payload.path("name").asText("Campaign"),
                payload.path("status").asText("ACTIVE"),
                payload.path("visibility").asText("PUBLIC"),
                payload.path("revision").asLong(1L)));
      } else if ("ticketing.inventory.events.v1".equals(topic)
          && payload.hasNonNull("performanceId")
          && payload.hasNonNull("offerId")) {
        availabilityHandler.handle(
            new ApplyAvailabilitySnapshotCommand(
                eventId,
                UUID.fromString(payload.get("performanceId").asText()),
                UUID.fromString(payload.get("offerId").asText()),
                UUID.fromString(payload.path("categoryId").asText(UUID.randomUUID().toString())),
                payload.path("sourceType").asText("GENERAL"),
                payload.path("sequence").asLong(1L),
                List.of(
                    new LaneAvailabilityInput(
                        payload.path("laneId").asInt(0),
                        payload.path("available").asInt(0),
                        payload.hasNonNull("remainingQuota")
                            ? payload.get("remainingQuota").asInt()
                            : null))));
      } else if (("ticketing.booking.events.v1".equals(topic)
              || "ticketing.entitlement.events.v1".equals(topic))
          && payload.hasNonNull("bookingId")
          && payload.hasNonNull("customerId")) {
        bookingHandler.handle(
            new ApplyBookingEventCommand(
                eventId,
                UUID.fromString(payload.get("bookingId").asText()),
                UUID.fromString(payload.get("customerId").asText()),
                payload.path("bookingStatus").asText("PENDING_PAYMENT"),
                payload.path("paymentStatus").asText("AWAITING_PAYMENT"),
                payload.path("fulfillmentStatus").asText("NOT_STARTED"),
                payload.path("sourceVersion").asLong(Instant.now().toEpochMilli()),
                eventType.isBlank() ? "BookingUpdated" : eventType,
                payload.toString()));
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Skipping non-projectable Kafka record on {}: {}", topic, ex.getMessage());
    }
  }
}
