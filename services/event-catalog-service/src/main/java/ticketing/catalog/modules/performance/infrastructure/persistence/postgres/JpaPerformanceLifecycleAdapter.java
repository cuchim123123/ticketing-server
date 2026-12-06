package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import ticketing.catalog.modules.performance.application.models.OutboxEntrySummary;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;

public final class JpaPerformanceLifecycleAdapter implements PerformanceLifecyclePort {
  private static final String CANONICAL_CATALOG_TOPIC = "ticketing.catalog.events.v1";
  private static final Pattern EVENT_ID_PATTERN =
      Pattern.compile("\"eventId\"\\s*:\\s*\"([0-9a-fA-F\\-]{36})\"");

  private final SpringDataCatalogOutboxRepository outboxRepository;
  private final SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataCatalogInboxRepository inboxRepository;
  private final SpringDataPerformanceBarrierRepository barrierRepository;

  public JpaPerformanceLifecycleAdapter(
      SpringDataCatalogOutboxRepository outboxRepository,
      SpringDataCatalogOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCatalogKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCatalogKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCatalogInboxRepository inboxRepository,
      SpringDataPerformanceBarrierRepository barrierRepository) {
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.sqsCursorRepository =
        Objects.requireNonNull(sqsCursorRepository, "sqsCursorRepository required");
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.barrierRepository =
        Objects.requireNonNull(barrierRepository, "barrierRepository required");
  }

  @Override
  public boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    return inboxRepository.insertIgnore(messageId, producer, operationId, messageType, now) > 0;
  }

  @Override
  public void enqueueOutbox(
      UUID id,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String destinationType,
      String topicOrQueue,
      String partitionOrGroupKey,
      UUID operationId,
      UUID correlationId,
      String payloadJson,
      Instant now) {
    if ("KAFKA".equalsIgnoreCase(destinationType)) {
      UUID catalogEventId = extractEventId(payloadJson);
      // Partition by catalogEventId when present so EventCreated and PerformancePublished share
      // one strictly monotonic kafka_outbox_cursors sequence (AUD-04).
      String partitionKey =
          catalogEventId != null ? catalogEventId.toString() : partitionOrGroupKey;
      long seq = kafkaCursorRepository.allocateNextSequence(partitionKey, now);
      String enriched =
          enrichCatalogKafkaPayload(payloadJson, eventType, id, catalogEventId, seq, now);
      String topic =
          (topicOrQueue == null || topicOrQueue.isBlank() || "catalog.events".equals(topicOrQueue))
              ? CANONICAL_CATALOG_TOPIC
              : topicOrQueue;
      kafkaOutboxRepository.saveAndFlush(
          new CatalogKafkaOutboxJpaEntity(
              id,
              aggregateType,
              aggregateId,
              aggregateVersion,
              eventType,
              topic,
              partitionKey,
              seq,
              operationId,
              correlationId,
              enriched,
              now));
      return;
    }
    long seq = sqsCursorRepository.allocateNextSequence(partitionOrGroupKey, now);
    outboxRepository.saveAndFlush(
        new CatalogOutboxJpaEntity(
            id,
            aggregateType,
            aggregateId,
            aggregateVersion,
            eventType,
            destinationType,
            topicOrQueue,
            partitionOrGroupKey,
            seq,
            operationId,
            correlationId,
            payloadJson,
            now));
  }

  @Override
  public void recordBarrierAck(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      Instant now) {
    recordBarrierAck(
        performanceId,
        barrierType,
        participant,
        operationId,
        sealedReservationCount,
        List.of(),
        now);
  }

  @Override
  public void recordBarrierAck(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      List<UUID> sealedReservationIds,
      Instant now) {
    PerformanceBarrierJpaEntity.BarrierKey key =
        new PerformanceBarrierJpaEntity.BarrierKey(performanceId, barrierType, participant);
    if (barrierRepository.existsById(key)) {
      return;
    }
    String idsJson =
        (sealedReservationIds == null || sealedReservationIds.isEmpty())
            ? null
            : sealedReservationIds.stream().map(UUID::toString).collect(Collectors.joining(","));
    barrierRepository.saveAndFlush(
        new PerformanceBarrierJpaEntity(
            performanceId,
            barrierType,
            participant,
            operationId,
            sealedReservationCount,
            idsJson,
            now));
  }

  @Override
  public Set<String> findAcknowledgedParticipants(UUID performanceId, String barrierType) {
    return barrierRepository.findByPerformanceIdAndBarrierType(performanceId, barrierType).stream()
        .map(PerformanceBarrierJpaEntity::getParticipant)
        .collect(Collectors.toUnmodifiableSet());
  }

  @Override
  public int sumSealedReservationCount(UUID performanceId, String barrierType) {
    return barrierRepository.findByPerformanceIdAndBarrierType(performanceId, barrierType).stream()
        .mapToInt(PerformanceBarrierJpaEntity::getSealedReservationCount)
        .sum();
  }

  @Override
  public List<UUID> collectSealedReservationIds(UUID performanceId, String barrierType) {
    java.util.LinkedHashSet<UUID> all = new java.util.LinkedHashSet<>();
    for (PerformanceBarrierJpaEntity row :
        barrierRepository.findByPerformanceIdAndBarrierType(performanceId, barrierType)) {
      String raw = row.getSealedReservationIdsJson();
      if (raw != null && !raw.isBlank()) {
        for (String token : raw.split(",")) {
          String clean = token.trim();
          if (!clean.isEmpty()) {
            all.add(UUID.fromString(clean));
          }
        }
      }
    }
    return List.copyOf(all);
  }

  @Override
  public List<OutboxEntrySummary> listOutboxEventsForAggregate(UUID aggregateId) {
    List<OutboxEntrySummary> merged = new ArrayList<>();
    for (CatalogOutboxJpaEntity row :
        outboxRepository.findByAggregateIdOrderByOccurredAtAsc(aggregateId)) {
      merged.add(
          new OutboxEntrySummary(
              row.getId(),
              row.getEventType(),
              row.getDestinationType(),
              row.getTopicOrQueue(),
              row.getPartitionOrGroupKey(),
              row.getOperationId(),
              row.getPayloadJson(),
              row.getStatus(),
              row.getOccurredAt()));
    }
    for (CatalogKafkaOutboxJpaEntity row :
        kafkaOutboxRepository.findByAggregateIdOrderByOccurredAtAscGroupSequenceAsc(aggregateId)) {
      merged.add(
          new OutboxEntrySummary(
              row.getId(),
              row.getEventType(),
              "KAFKA",
              row.getTopic(),
              row.getPartitionKey(),
              row.getOperationId(),
              row.getPayloadJson(),
              row.getPublishedAt() != null ? "PUBLISHED" : "PENDING",
              row.getOccurredAt()));
    }
    merged.sort(Comparator.comparing(OutboxEntrySummary::occurredAt));
    return List.copyOf(merged);
  }

  private String enrichCatalogKafkaPayload(
      String payloadJson,
      String eventType,
      UUID outboxId,
      UUID catalogEventId,
      long sourceVersion,
      Instant occurredAt) {
    String trimmed = payloadJson == null ? "{}" : payloadJson.trim();
    if (!trimmed.startsWith("{") || trimmed.length() < 2) {
      return payloadJson;
    }
    String slug = null;
    String title = null;
    if (catalogEventId != null
        && (!trimmed.contains("\"slug\"") || !trimmed.contains("\"title\""))) {
      List<Object[]> meta = kafkaOutboxRepository.findEventMetadata(catalogEventId);
      if (meta != null
          && !meta.isEmpty()
          && meta.getFirst() != null
          && meta.getFirst().length >= 2) {
        slug = meta.getFirst()[0] != null ? meta.getFirst()[0].toString() : null;
        title = meta.getFirst()[1] != null ? meta.getFirst()[1].toString() : null;
      }
    }
    StringBuilder prefix = new StringBuilder("{");
    if (!trimmed.contains("\"eventType\"")) {
      appendField(prefix, "eventType", escapeJson(eventType), true);
    }
    if (!trimmed.contains("\"outboxEventId\"")) {
      appendField(prefix, "outboxEventId", outboxId.toString(), true);
    }
    if (slug != null && !trimmed.contains("\"slug\"")) {
      appendField(prefix, "slug", escapeJson(slug), true);
    }
    if (title != null && !trimmed.contains("\"title\"")) {
      appendField(prefix, "title", escapeJson(title), true);
    }
    if (!trimmed.contains("\"sourceVersion\"")) {
      appendField(prefix, "sourceVersion", Long.toString(sourceVersion), false);
    }
    if (!trimmed.contains("\"occurredAt\"")) {
      appendField(prefix, "occurredAt", occurredAt.toString(), true);
    }
    if (trimmed.equals("{}")) {
      return prefix.append('}').toString();
    }
    if (prefix.length() > 1) {
      prefix.append(',');
    }
    return prefix.append(trimmed.substring(1)).toString();
  }

  private static void appendField(StringBuilder sb, String name, String value, boolean quoted) {
    if (sb.length() > 1) {
      sb.append(',');
    }
    sb.append('"').append(name).append("\":");
    if (quoted) {
      sb.append('"').append(value).append('"');
    } else {
      sb.append(value);
    }
  }

  private static UUID extractEventId(String payloadJson) {
    if (payloadJson == null || payloadJson.isBlank()) {
      return null;
    }
    Matcher m = EVENT_ID_PATTERN.matcher(payloadJson);
    if (m.find()) {
      return UUID.fromString(m.group(1));
    }
    return null;
  }

  private static String escapeJson(String raw) {
    if (raw == null) {
      return "";
    }
    return raw.replace("\\", "\\\\").replace("\"", "\\\"");
  }
}
