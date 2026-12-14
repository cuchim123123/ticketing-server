package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * Durable DynamoDB integration outbox relay worker with per-item lease claiming, per-record fault
 * isolation and bounded poison quarantine (AUD-02), and canonical {@code OfferAvailabilityChanged}
 * Kafka contract emission for {@code read-projection-service} (AUD-04).
 */
final class InventoryOutboxRelayWorker {
  static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int OUTBOX_ITEM_LEASE_SECONDS = 30;
  private static final long EPOCH_SEQUENCE_STRIDE = 1_000_000_000L;
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryOutboxRelayWorker.class);

  private final InventoryJournalStorePort journalStore;
  private final InventoryLaneEnginePort laneEngine;
  private final LaneOwnershipPort ownership;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String bookingCommandsQueueName;
  private final String eventsTopic;

  InventoryOutboxRelayWorker(
      InventoryJournalStorePort journalStore,
      InventoryLaneEnginePort laneEngine,
      LaneOwnershipPort ownership,
      KafkaTemplate<String, String> kafkaTemplate,
      SqsQueueEnvelopeSupport sqsSupport,
      ObjectMapper objectMapper,
      Clock clock,
      String bookingCommandsQueueName,
      String eventsTopic) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.sqsSupport = Objects.requireNonNull(sqsSupport, "sqsSupport required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.bookingCommandsQueueName =
        Objects.requireNonNull(bookingCommandsQueueName, "bookingCommandsQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  void runRelayStep() {
    for (int round = 0; round < 10; round++) {
      List<OutboxEventRecord> unpublished;
      try {
        unpublished = journalStore.listUnpublishedOutboxEvents(50);
      } catch (RuntimeException ex) {
        LOGGER.warn("DynamoDB outbox query error (will retry): {}", ex.getMessage());
        return;
      }
      if (unpublished.isEmpty()) {
        break;
      }
      boolean progressed = false;
      for (OutboxEventRecord rec : unpublished) {
        if (Thread.currentThread().isInterrupted()) {
          return;
        }
        Instant now = clock.instant();
        if (!journalStore.tryClaimOutboxItem(
            rec, ownership.ownerInstanceId(), now, OUTBOX_ITEM_LEASE_SECONDS)) {
          continue;
        }
        try {
          relaySingleRecord(rec, now);
          journalStore.markOutboxPublished(rec);
          progressed = true;
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          return;
        } catch (Exception ex) {
          int attempts =
              journalStore.recordOutboxFailure(rec, ex.getMessage(), now, MAX_OUTBOX_ATTEMPTS);
          if (attempts >= MAX_OUTBOX_ATTEMPTS) {
            LOGGER.error(
                "Quarantined poison inventory outbox item id={} type={} after {} attempts: {}",
                rec.eventId(),
                rec.eventType(),
                attempts,
                ex.getMessage());
          } else {
            LOGGER.warn(
                "Inventory outbox relay failed for id={} type={} attempt={}/{}: {}",
                rec.eventId(),
                rec.eventType(),
                attempts,
                MAX_OUTBOX_ATTEMPTS,
                ex.getMessage());
          }
        }
      }
      if (!progressed) {
        break;
      }
    }
  }

  private void relaySingleRecord(OutboxEventRecord rec, Instant now)
      throws JsonProcessingException, InterruptedException, ExecutionException, TimeoutException {
    if ("OfferAvailabilityChanged".equals(rec.eventType())) {
      publishCanonicalAvailabilityEvents(rec, now);
      return;
    }

    String envelopeJson = objectMapper.writeValueAsString(rec);
    kafkaTemplate
        .send(eventsTopic, rec.partitionKey(), envelopeJson)
        .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);

    if ("ReservationAccepted".equals(rec.eventType())) {
      String matPayload = enrichMaterializePayload(rec.payloadJson());
      sqsSupport.sendFifoOrThrow(
          bookingCommandsQueueName,
          rec.aggregateId().toString(),
          "mat-" + rec.eventId(),
          sqsSupport.buildCommandJson("MaterializeBooking", matPayload, rec.eventId().toString()));
    }

    if ("ReservationAccepted".equals(rec.eventType())
        || "ReservationCommitted".equals(rec.eventType())
        || "ReservationReleased".equals(rec.eventType())) {
      publishCanonicalAvailabilityEvents(rec, now);
    }
  }

  private void publishCanonicalAvailabilityEvents(OutboxEventRecord rec, Instant now)
      throws JsonProcessingException, InterruptedException, ExecutionException, TimeoutException {
    UUID performanceId = extractPerformanceId(rec);
    if (performanceId == null) {
      return;
    }
    List<LaneStateSnapshot> laneSnapshots = loadPerformanceLaneSnapshots(performanceId, now);
    if (laneSnapshots.isEmpty()) {
      return;
    }

    Set<UUID> targetOfferIds = extractTargetOfferIds(rec.payloadJson());
    Map<UUID, OfferPolicy> policiesByOffer = new LinkedHashMap<>();
    for (LaneStateSnapshot snap : laneSnapshots) {
      snap.offerPolicies().forEach(policiesByOffer::putIfAbsent);
    }
    if (policiesByOffer.isEmpty()) {
      return;
    }

    long monotonicVersion =
        Math.addExact(Math.multiplyExact(rec.epoch(), EPOCH_SEQUENCE_STRIDE), rec.sequence());

    for (OfferPolicy policy : policiesByOffer.values()) {
      if (!targetOfferIds.isEmpty() && !targetOfferIds.contains(policy.offerId())) {
        continue;
      }
      List<Map<String, Object>> laneEntries = new ArrayList<>(laneSnapshots.size());
      for (LaneStateSnapshot snap : laneSnapshots) {
        CategoryBucket bucket = snap.categoryBuckets().get(policy.categoryId());
        int sourceStock = 0;
        if (bucket != null) {
          sourceStock =
              policy.sourceType() == InventorySourceType.DEDICATED
                  ? bucket.dedicatedAvailableByOffer().getOrDefault(policy.offerId(), 0)
                  : bucket.generalAvailable();
        }
        Map<String, Object> laneMap = new LinkedHashMap<>();
        laneMap.put("laneId", snap.laneKey().laneId());
        laneMap.put("availableSourceStock", Math.max(0, sourceStock));
        Integer remainingQuota = snap.remainingQuotaByOffer().get(policy.offerId());
        if (remainingQuota != null) {
          laneMap.put("remainingOfferQuota", Math.max(0, remainingQuota));
        }
        laneEntries.add(laneMap);
      }

      UUID availEventId =
          UUID.nameUUIDFromBytes(
              ("avail:" + rec.eventId() + ":" + policy.offerId()).getBytes(StandardCharsets.UTF_8));
      Map<String, Object> payload = new LinkedHashMap<>();
      payload.put("eventId", availEventId.toString());
      payload.put("eventType", "OfferAvailabilityChanged");
      payload.put("performanceId", performanceId.toString());
      payload.put("offerId", policy.offerId().toString());
      payload.put("categoryId", policy.categoryId().toString());
      payload.put("sourceType", policy.sourceType().name());
      payload.put("sequence", monotonicVersion);
      payload.put("sourceVersion", monotonicVersion);
      payload.put("lanes", laneEntries);
      payload.put("occurredAt", rec.occurredAt().toString());

      Map<String, Object> envelope = new LinkedHashMap<>();
      envelope.put("eventId", availEventId.toString());
      envelope.put("eventType", "OfferAvailabilityChanged");
      envelope.put("payload", payload);

      kafkaTemplate
          .send(
              eventsTopic,
              performanceId + ":" + policy.offerId(),
              objectMapper.writeValueAsString(envelope))
          .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }
  }

  private List<LaneStateSnapshot> loadPerformanceLaneSnapshots(UUID performanceId, Instant now) {
    List<LaneKey> keys = new ArrayList<>();
    for (LaneLease lease : journalStore.listAllLeases()) {
      if (performanceId.equals(lease.laneKey().performanceId())) {
        keys.add(lease.laneKey());
      }
    }
    if (keys.isEmpty()) {
      int lanes = laneEngine.configuredLaneCount(performanceId);
      for (int i = 0; i < lanes; i++) {
        keys.add(new LaneKey(performanceId, i));
      }
    }
    List<LaneStateSnapshot> snapshots = new ArrayList<>(keys.size());
    for (LaneKey key : keys) {
      Optional<LaneStateSnapshot> snap = Optional.empty();
      try {
        snap = laneEngine.snapshotLaneCompact(key);
      } catch (RuntimeException ex) {
        LOGGER.debug(
            "Live lane snapshot unavailable for {} (falling back to certified snapshot): {}",
            key.fifoGroupId(),
            ex.getMessage());
      }
      if (snap.isEmpty()) {
        snap = journalStore.findLatestCertifiedSnapshot(key);
      }
      snap.ifPresent(snapshots::add);
    }
    return snapshots;
  }

  private UUID extractPerformanceId(OutboxEventRecord rec) {
    String partitionKey = rec.partitionKey();
    if (partitionKey != null && partitionKey.startsWith("perf:")) {
      int laneIdx = partitionKey.indexOf(":lane:");
      if (laneIdx > 5) {
        try {
          return UUID.fromString(partitionKey.substring(5, laneIdx));
        } catch (IllegalArgumentException ex) {
          LOGGER.debug(
              "Non-UUID performanceId in partitionKey {}: {}", partitionKey, ex.getMessage());
        }
      }
    }
    try {
      JsonNode node = objectMapper.readTree(rec.payloadJson());
      if (node.hasNonNull("performanceId")) {
        return UUID.fromString(node.get("performanceId").asText());
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.debug(
          "Unable to extract performanceId from outbox {}: {}", rec.eventId(), ex.getMessage());
    }
    return null;
  }

  private Set<UUID> extractTargetOfferIds(String payloadJson) {
    Set<UUID> offerIds = new LinkedHashSet<>();
    try {
      JsonNode node = objectMapper.readTree(payloadJson);
      if (node.hasNonNull("offerId")) {
        offerIds.add(UUID.fromString(node.get("offerId").asText()));
      }
      JsonNode policyNode = node.path("policy");
      if (policyNode.isObject() && policyNode.hasNonNull("offerId")) {
        offerIds.add(UUID.fromString(policyNode.get("offerId").asText()));
      }
      JsonNode lines = node.path("lines");
      if (lines.isArray()) {
        for (JsonNode line : lines) {
          if (line.hasNonNull("offerId")) {
            offerIds.add(UUID.fromString(line.get("offerId").asText()));
          }
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.debug("Unable to extract offerIds from outbox payload: {}", ex.getMessage());
    }
    return offerIds;
  }

  private String enrichMaterializePayload(String snapshotJson) throws JsonProcessingException {
    JsonNode node = objectMapper.readTree(snapshotJson);
    Map<String, Object> flat = new LinkedHashMap<>();
    node.properties().forEach(e -> flat.put(e.getKey(), e.getValue()));
    JsonNode lines = node.path("lines");
    if (!lines.isArray() || lines.isEmpty()) {
      throw new IllegalStateException(
          "ReservationAccepted snapshot missing commercial lines: " + snapshotJson);
    }
    long totalAmountMinorUnits = 0L;
    String currency = null;
    for (JsonNode line : lines) {
      int qty = line.path("quantity").asInt(0);
      long unitPrice = line.path("unitPriceMinorUnits").asLong(-1L);
      String lineCurrency = line.path("currency").asText("");
      if (qty <= 0 || unitPrice < 0L || lineCurrency.isBlank()) {
        throw new IllegalStateException("Invalid commercial reservation line: " + line);
      }
      if (currency == null) {
        currency = lineCurrency;
      } else if (!currency.equals(lineCurrency)) {
        throw new IllegalStateException("Mixed currencies in reservation lines: " + lines);
      }
      totalAmountMinorUnits =
          Math.addExact(totalAmountMinorUnits, Math.multiplyExact((long) qty, unitPrice));
    }
    flat.put("totalAmountMinorUnits", totalAmountMinorUnits);
    flat.put("currency", currency);
    if (node.hasNonNull("performanceId")) {
      try {
        UUID perfId = UUID.fromString(node.get("performanceId").asText());
        journalStore
            .findPerformanceCutoffs(perfId)
            .ifPresent(
                cutoffs -> {
                  flat.putIfAbsent("lastSellableAt", cutoffs.lastSellableAt().toString());
                  flat.putIfAbsent("checkInClosesAt", cutoffs.checkInClosesAt().toString());
                });
      } catch (IllegalArgumentException ignored) {
        LOGGER.debug("Non-UUID performanceId in materialize snapshot");
      }
    }
    return objectMapper.writeValueAsString(flat);
  }
}
