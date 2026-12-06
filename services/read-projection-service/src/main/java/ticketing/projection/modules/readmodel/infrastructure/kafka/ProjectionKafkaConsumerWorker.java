package ticketing.projection.modules.readmodel.infrastructure.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotCommand;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.models.LaneAvailabilityInput;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionMetricsPort;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

/**
 * Production Kafka integration-event consumer updating MongoDB materialized views, S3/Redis
 * generation-fenced public snapshots, and Projection Redis Pub/Sub realtime SSE streams. Enforces
 * canonical topic ownership (AUD-04), real projection lag metrics (AUD-13), and bounded per-offset
 * retries with Kafka DLT publication ({@code ticketing.projection.dlt.v1}).
 */
public final class ProjectionKafkaConsumerWorker {
  static final String DLT_TOPIC = "ticketing.projection.dlt.v1";
  static final int MAX_OFFSET_RETRIES = 5;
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
  private final Predicate<UUID> entitlementInboxMarker;
  private final ProjectionMetricsPort metrics;
  private final Clock clock;
  private final BiFunction<String, String, CompletableFuture<?>> dltPublisher;
  private final ObjectMapper objectMapper;
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final Map<String, Integer> offsetRetryCounts = new ConcurrentHashMap<>();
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
    this(
        enabled,
        bootstrapServers,
        groupId,
        catalogHandler,
        campaignHandler,
        availabilityHandler,
        bookingHandler,
        null,
        ProjectionMetricsPort.NOOP,
        Clock.systemUTC(),
        null,
        objectMapper);
  }

  public ProjectionKafkaConsumerWorker(
      boolean enabled,
      String bootstrapServers,
      String groupId,
      ApplyCatalogEventHandler catalogHandler,
      ApplyCampaignEventHandler campaignHandler,
      ApplyAvailabilitySnapshotHandler availabilityHandler,
      ApplyBookingEventHandler bookingHandler,
      ProjectionStorePort store,
      ProjectionMetricsPort metrics,
      Clock clock,
      KafkaTemplate<String, String> dltKafkaTemplate,
      ObjectMapper objectMapper) {
    this.enabled = enabled;
    this.bootstrapServers = Objects.requireNonNull(bootstrapServers, "bootstrapServers required");
    this.groupId = Objects.requireNonNull(groupId, "groupId required");
    this.catalogHandler = Objects.requireNonNull(catalogHandler, "catalogHandler required");
    this.campaignHandler = Objects.requireNonNull(campaignHandler, "campaignHandler required");
    this.availabilityHandler =
        Objects.requireNonNull(availabilityHandler, "availabilityHandler required");
    this.bookingHandler = Objects.requireNonNull(bookingHandler, "bookingHandler required");
    this.entitlementInboxMarker = store == null ? null : store::markEventProcessedOnce;
    this.metrics = metrics == null ? ProjectionMetricsPort.NOOP : metrics;
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.dltPublisher =
        dltKafkaTemplate == null ? null : (k, v) -> dltKafkaTemplate.send(DLT_TOPIC, k, v);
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
    String offsetKey = topic + ":" + record.partition() + ":" + record.offset();
    String rawValue = record.value();
    if (rawValue == null || rawValue.isBlank()) {
      offsetRetryCounts.remove(offsetKey);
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
      dispatchTopicEvent(topic, eventType, eventId, root, payload);
      recordLag(root, payload, record);
      offsetRetryCounts.remove(offsetKey);
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn(
          "Routing invalid/contract-violating Kafka record to DLT topic={} offset={}: {}",
          topic,
          record.offset(),
          ex.getMessage());
      publishToDlt(record, "PERMANENT_CONTRACT_ERROR:" + ex.getMessage());
      offsetRetryCounts.remove(offsetKey);
      return true;
    } catch (RuntimeException ex) {
      int attempts = offsetRetryCounts.merge(offsetKey, 1, Integer::sum);
      if (attempts >= MAX_OFFSET_RETRIES) {
        LOGGER.error(
            "Routing Kafka record to DLT after {} transient failures topic={} offset={}: {}",
            attempts,
            topic,
            record.offset(),
            ex.getMessage());
        publishToDlt(record, "RETRY_EXHAUSTED(" + attempts + "):" + ex.getMessage());
        offsetRetryCounts.remove(offsetKey);
        return true;
      }
      LOGGER.warn(
          "Transient projection persistence failure attempt={}/{} on {} offset={} (will retry): {}",
          attempts,
          MAX_OFFSET_RETRIES,
          topic,
          record.offset(),
          ex.getMessage());
      return false;
    }
  }

  private void dispatchTopicEvent(
      String topic, String eventType, UUID eventId, JsonNode root, JsonNode payload) {
    switch (topic) {
      case "ticketing.catalog.events.v1" -> {
        if (!payload.hasNonNull("eventId")) {
          throw new IllegalArgumentException("Catalog event missing eventId");
        }
        String slug = requireNonBlankText(payload, "slug", topic);
        String title = requireNonBlankText(payload, "title", topic);
        String status = requireNonBlankText(payload, "status", topic);
        long sourceVersion = requirePositiveLong(payload, "sourceVersion", topic);
        catalogHandler.handle(
            new ApplyCatalogEventCommand(
                eventId,
                UUID.fromString(payload.get("eventId").asText()),
                slug,
                title,
                status,
                sourceVersion));
      }
      case "ticketing.campaign.events.v1" -> {
        if (!payload.hasNonNull("campaignId")) {
          throw new IllegalArgumentException("Campaign event missing campaignId");
        }
        UUID catalogEventId =
            payload.hasNonNull("eventId") && !payload.get("eventId").asText().isBlank()
                ? UUID.fromString(payload.get("eventId").asText())
                : UUID.fromString(payload.get("campaignId").asText());
        String name = requireNonBlankText(payload, "name", topic);
        String visibility = requireNonBlankText(payload, "visibility", topic);
        String status = requireNonBlankText(payload, "status", topic);
        long revision = requirePositiveLong(payload, "revision", topic);
        campaignHandler.handle(
            new ApplyCampaignEventCommand(
                eventId,
                UUID.fromString(payload.get("campaignId").asText()),
                catalogEventId,
                name,
                visibility,
                status,
                revision));
      }
      case "ticketing.inventory.events.v1" -> {
        // Only OfferAvailabilityChanged carries per-lane availability snapshots; lifecycle events
        // (ReservationAccepted/Committed/Released) on the same topic are ignored cleanly.
        if (!payload.hasNonNull("performanceId")
            || !payload.hasNonNull("offerId")
            || !payload.hasNonNull("categoryId")) {
          return;
        }
        List<LaneAvailabilityInput> lanes = parseLanes(payload);
        long seq =
            payload.hasNonNull("sequence")
                ? payload.get("sequence").asLong()
                : requirePositiveLong(payload, "sourceVersion", topic);
        String sourceType = requireNonBlankText(payload, "sourceType", topic);
        availabilityHandler.handle(
            new ApplyAvailabilitySnapshotCommand(
                eventId,
                UUID.fromString(payload.get("performanceId").asText()),
                UUID.fromString(payload.get("offerId").asText()),
                UUID.fromString(payload.get("categoryId").asText()),
                sourceType,
                seq,
                lanes));
      }
      case "ticketing.booking.events.v1" -> {
        // Canonical owner of projection_bookings (AUD-04): require explicit fields; never
        // fabricate.
        if (!payload.hasNonNull("bookingId") || !payload.hasNonNull("customerId")) {
          throw new IllegalArgumentException("Booking event missing bookingId or customerId");
        }
        String bookingStatus = requireNonBlankText(payload, "bookingStatus", topic);
        String paymentStatus = requireNonBlankText(payload, "paymentStatus", topic);
        String fulfillmentStatus = requireNonBlankText(payload, "fulfillmentStatus", topic);
        long sourceVersion = requirePositiveLong(payload, "sourceVersion", topic);
        bookingHandler.handle(
            new ApplyBookingEventCommand(
                eventId,
                UUID.fromString(payload.get("bookingId").asText()),
                UUID.fromString(payload.get("customerId").asText()),
                bookingStatus,
                paymentStatus,
                fulfillmentStatus,
                sourceVersion,
                eventType.isBlank() ? "BookingUpdated" : eventType,
                payload.toString()));
      }
      case "ticketing.entitlement.events.v1" -> {
        // Entitlement events NEVER clobber booking-owned projection_bookings (AUD-04).
        if (entitlementInboxMarker != null) {
          entitlementInboxMarker.test(eventId);
        }
      }
      default -> LOGGER.debug("Ignoring unrecognized projection topic={}", topic);
    }
  }

  private void recordLag(JsonNode root, JsonNode payload, ConsumerRecord<String, String> record) {
    Instant occurredAt = extractOccurredAt(root, payload, record);
    if (occurredAt != null) {
      Duration lag = Duration.between(occurredAt, clock.instant());
      metrics.recordProjectionLag(lag.isNegative() ? Duration.ZERO : lag);
    }
  }

  private Instant extractOccurredAt(
      JsonNode root, JsonNode payload, ConsumerRecord<String, String> record) {
    String raw = extractTextField(payload, root, "occurredAt");
    if (!raw.isBlank()) {
      try {
        return Instant.parse(raw);
      } catch (DateTimeParseException ex) {
        LOGGER.debug("Unparseable occurredAt timestamp '{}': {}", raw, ex.getMessage());
      }
    }
    if (record.timestamp() > 0L) {
      return Instant.ofEpochMilli(record.timestamp());
    }
    return null;
  }

  private void publishToDlt(ConsumerRecord<String, String> record, String reason) {
    if (dltPublisher == null) {
      return;
    }
    try {
      Map<String, Object> dltEnvelope = new LinkedHashMap<>();
      dltEnvelope.put("originalTopic", record.topic());
      dltEnvelope.put("originalPartition", record.partition());
      dltEnvelope.put("originalOffset", record.offset());
      dltEnvelope.put("originalKey", record.key());
      dltEnvelope.put("reason", reason);
      dltEnvelope.put("rawValue", record.value());
      dltEnvelope.put("deadLetteredAt", clock.instant().toString());
      String key = record.key() != null ? record.key() : record.topic() + ":" + record.offset();
      dltPublisher
          .apply(key, objectMapper.writeValueAsString(dltEnvelope))
          .get(5L, TimeUnit.SECONDS);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    } catch (Exception ex) {
      LOGGER.error(
          "Failed publishing projection DLT record topic={} offset={}: {}",
          record.topic(),
          record.offset(),
          ex.getMessage());
    }
  }

  private static String requireNonBlankText(JsonNode node, String field, String topic) {
    if (!node.hasNonNull(field) || node.get(field).asText("").isBlank()) {
      throw new IllegalArgumentException(
          "Missing required non-blank field '" + field + "' on " + topic);
    }
    return node.get(field).asText();
  }

  private static long requirePositiveLong(JsonNode node, String field, String topic) {
    if (!node.hasNonNull(field) || !node.get(field).isNumber()) {
      throw new IllegalArgumentException(
          "Missing required numeric field '" + field + "' on " + topic);
    }
    long val = node.get(field).asLong(-1L);
    if (val < 0L) {
      throw new IllegalArgumentException("Negative value for field '" + field + "' on " + topic);
    }
    return val;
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

  private static String extractTextField(JsonNode primary, JsonNode secondary, String field) {
    if (primary != null && primary.hasNonNull(field) && !primary.get(field).asText().isBlank()) {
      return primary.get(field).asText();
    }
    if (secondary != null
        && secondary.hasNonNull(field)
        && !secondary.get(field).asText().isBlank()) {
      return secondary.get(field).asText();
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
    String candidate = readHeaderUtf8(record, "id");
    if (candidate.isBlank() && root != null && root != payload && root.hasNonNull("eventId")) {
      candidate = root.get("eventId").asText("");
    }
    if (!candidate.isBlank()) {
      try {
        return UUID.fromString(candidate);
      } catch (IllegalArgumentException ex) {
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
