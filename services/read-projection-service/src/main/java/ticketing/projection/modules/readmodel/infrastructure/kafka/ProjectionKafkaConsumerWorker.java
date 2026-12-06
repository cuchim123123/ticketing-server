package ticketing.projection.modules.readmodel.infrastructure.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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
 * generation-fenced public snapshots, and Projection Redis Pub/Sub realtime SSE streams. Commits
 * offsets strictly after durable projection persistence.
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
    executor.execute(this::consumeLoopGuarded);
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

  private void consumeLoopGuarded() {
    while (running.get()) {
      try {
        consumeLoop();
      } catch (WakeupException ex) {
        if (!running.get()) {
          return;
        }
      } catch (RuntimeException ex) {
        LOGGER.warn("Projection Kafka consumer error (will reconnect): {}", ex.getMessage());
        pauseBriefly();
      } catch (Throwable ex) {
        LOGGER.error("Uncaught error in projection Kafka consumer: {}", ex.getMessage());
        pauseBriefly();
      }
    }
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
        boolean batchDurable = true;
        for (ConsumerRecord<String, String> record : records) {
          if (!processRecord(record)) {
            batchDurable = false;
            break;
          }
        }
        if (batchDurable) {
          kafkaConsumer.commitSync();
        } else {
          // Do not advance offsets on transient store failure; force seek/re-poll on next session
          return;
        }
      }
    } finally {
      this.consumer = null;
    }
  }

  boolean processRecord(ConsumerRecord<String, String> record) {
    String topic = record.topic();
    String rawValue = record.value();
    if (rawValue == null || rawValue.isBlank()) {
      return true;
    }
    try {
      JsonNode root = objectMapper.readTree(rawValue);
      JsonNode payload = unwrapPayload(root);

      String eventType = extractTextField(root, payload, "eventType");
      if (eventType.isBlank()) {
        eventType = readHeaderUtf8(record, "eventType");
      }

      UUID eventId = resolveEventId(root, payload, record, topic);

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
        UUID catalogEventId =
            payload.hasNonNull("eventId") && !payload.get("eventId").asText().isBlank()
                ? UUID.fromString(payload.get("eventId").asText())
                : UUID.fromString(payload.get("campaignId").asText());
        campaignHandler.handle(
            new ApplyCampaignEventCommand(
                eventId,
                UUID.fromString(payload.get("campaignId").asText()),
                catalogEventId,
                payload.path("name").asText("Campaign"),
                payload.path("visibility").asText("RESTRICTED"),
                payload.path("status").asText("ACTIVE"),
                payload.path("revision").asLong(1L)));
      } else if ("ticketing.inventory.events.v1".equals(topic)
          && payload.hasNonNull("performanceId")
          && payload.hasNonNull("offerId")
          && payload.hasNonNull("categoryId")) {
        List<LaneAvailabilityInput> lanes = parseLanes(payload);
        availabilityHandler.handle(
            new ApplyAvailabilitySnapshotCommand(
                eventId,
                UUID.fromString(payload.get("performanceId").asText()),
                UUID.fromString(payload.get("offerId").asText()),
                UUID.fromString(payload.get("categoryId").asText()),
                payload.path("sourceType").asText("GENERAL"),
                payload.path("sequence").asLong(payload.path("sourceVersion").asLong(1L)),
                lanes));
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
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Skipping malformed Kafka record on {}: {}", topic, ex.getMessage());
      return true;
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient projection persistence failure on {} offset={} (will retry): {}",
          topic,
          record.offset(),
          ex.getMessage());
      return false;
    }
  }

  private JsonNode unwrapPayload(JsonNode root) throws JsonProcessingException {
    JsonNode current = root;
    for (int depth = 0; depth < 3; depth++) {
      if (current == null || current.isNull()) {
        return objectMapper.createObjectNode();
      }
      if (current.isTextual()) {
        current = objectMapper.readTree(current.asText());
        continue;
      }
      if (current.has("payloadJson") && current.get("payloadJson").isTextual()) {
        current = objectMapper.readTree(current.get("payloadJson").asText());
        continue;
      }
      if (current.has("payload")) {
        JsonNode inner = current.get("payload");
        if (inner.isObject()) {
          current = inner;
          continue;
        }
        if (inner.isTextual()) {
          current = objectMapper.readTree(inner.asText());
          continue;
        }
      }
      break;
    }
    return current;
  }

  private static String extractTextField(JsonNode root, JsonNode payload, String field) {
    if (root != null && root.hasNonNull(field) && !root.get(field).asText().isBlank()) {
      return root.get(field).asText();
    }
    if (payload != null && payload.hasNonNull(field) && !payload.get(field).asText().isBlank()) {
      return payload.get(field).asText();
    }
    return "";
  }

  private static String readHeaderUtf8(ConsumerRecord<String, String> record, String headerName) {
    if (record.headers() == null) {
      return "";
    }
    var header = record.headers().lastHeader(headerName);
    if (header == null || header.value() == null || header.value().length == 0) {
      return "";
    }
    return new String(header.value(), StandardCharsets.UTF_8).trim();
  }

  private static UUID resolveEventId(
      JsonNode root, JsonNode payload, ConsumerRecord<String, String> record, String topic) {
    // 1. Debezium Outbox EventRouter always carries the unique outbox row UUID in Kafka header "id"
    String candidate = readHeaderUtf8(record, "id");
    // 2. Direct relay envelopes carry top-level {"eventId":"<outbox-uuid>","payload":{...}}.
    //    Never fall back to payload.eventId, which is the domain Concert Event UUID in catalog,
    //    campaign, and booking payloads and would collide across unrelated outbox messages!
    if (candidate.isBlank() && root != null && root != payload && root.hasNonNull("eventId")) {
      candidate = root.get("eventId").asText("");
    }
    if (!candidate.isBlank()) {
      try {
        return UUID.fromString(candidate);
      } catch (IllegalArgumentException ignored) {
        return UUID.nameUUIDFromBytes(candidate.getBytes(StandardCharsets.UTF_8));
      }
    }
    return UUID.nameUUIDFromBytes(
        (topic + ":" + record.partition() + ":" + record.offset())
            .getBytes(StandardCharsets.UTF_8));
  }

  private static List<LaneAvailabilityInput> parseLanes(JsonNode payload) {
    JsonNode lanesNode = payload.get("lanes");
    if (lanesNode != null && lanesNode.isArray() && !lanesNode.isEmpty()) {
      List<LaneAvailabilityInput> result = new ArrayList<>(lanesNode.size());
      for (JsonNode l : lanesNode) {
        int laneId = l.path("laneId").asInt(0);
        int avail =
            l.hasNonNull("availableSourceStock")
                ? l.get("availableSourceStock").asInt(0)
                : l.path("available").asInt(0);
        Integer quota = null;
        if (l.hasNonNull("remainingOfferQuota")) {
          quota = Integer.valueOf(l.get("remainingOfferQuota").asInt());
        } else if (l.hasNonNull("remainingQuota")) {
          quota = Integer.valueOf(l.get("remainingQuota").asInt());
        }
        result.add(new LaneAvailabilityInput(laneId, avail, quota));
      }
      return List.copyOf(result);
    }
    Integer singleQuota =
        payload.hasNonNull("remainingQuota")
            ? Integer.valueOf(payload.get("remainingQuota").asInt())
            : null;
    return List.of(
        new LaneAvailabilityInput(
            payload.path("laneId").asInt(0), payload.path("available").asInt(0), singleQuota));
  }

  private static void pauseBriefly() {
    try {
      Thread.sleep(500L);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }
}
