package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.campaign.modules.campaign.application.models.CampaignOutboxSummary;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;

public final class JpaCampaignLifecycleAdapter implements CampaignLifecyclePort {
  private static final String CANONICAL_CAMPAIGN_TOPIC = "ticketing.campaign.events.v1";

  private final SpringDataCampaignOutboxRepository outboxRepository;
  private final SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataCampaignInboxRepository inboxRepository;
  private final SpringDataCampaignBarrierRepository barrierRepository;

  public JpaCampaignLifecycleAdapter(
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignBarrierRepository barrierRepository) {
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
      long seq = kafkaCursorRepository.allocateNextSequence(partitionOrGroupKey, now);
      String topic =
          (topicOrQueue == null || topicOrQueue.isBlank() || "campaign.events".equals(topicOrQueue))
              ? CANONICAL_CAMPAIGN_TOPIC
              : topicOrQueue;
      String enriched = enrichKafkaPayload(payloadJson, eventType, id, seq, now);
      kafkaOutboxRepository.saveAndFlush(
          new CampaignKafkaOutboxJpaEntity(
              id,
              aggregateType,
              aggregateId,
              aggregateVersion,
              eventType,
              topic,
              partitionOrGroupKey,
              seq,
              operationId,
              correlationId,
              enriched,
              now));
      return;
    }
    long seq = sqsCursorRepository.allocateNextSequence(partitionOrGroupKey, now);
    outboxRepository.saveAndFlush(
        new CampaignOutboxJpaEntity(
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
      UUID campaignId, long revision, String participant, UUID operationId, Instant now) {
    CampaignBarrierJpaEntity.BarrierKey key =
        new CampaignBarrierJpaEntity.BarrierKey(campaignId, revision, participant);
    if (barrierRepository.existsById(key)) {
      return;
    }
    barrierRepository.saveAndFlush(
        new CampaignBarrierJpaEntity(campaignId, revision, participant, operationId, now));
  }

  @Override
  public Set<String> findAcknowledgedParticipants(UUID campaignId, long revision) {
    return barrierRepository.findByCampaignIdAndRevision(campaignId, revision).stream()
        .map(CampaignBarrierJpaEntity::getParticipant)
        .collect(Collectors.toUnmodifiableSet());
  }

  @Override
  public List<CampaignOutboxSummary> listOutboxEventsForAggregate(UUID aggregateId) {
    List<CampaignOutboxSummary> merged = new ArrayList<>();
    for (CampaignOutboxJpaEntity row :
        outboxRepository.findByAggregateIdOrderByOccurredAtAsc(aggregateId)) {
      merged.add(
          new CampaignOutboxSummary(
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
    for (CampaignKafkaOutboxJpaEntity row :
        kafkaOutboxRepository.findByAggregateIdOrderByOccurredAtAscGroupSequenceAsc(aggregateId)) {
      merged.add(
          new CampaignOutboxSummary(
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
    merged.sort(Comparator.comparing(CampaignOutboxSummary::occurredAt));
    return List.copyOf(merged);
  }

  private static String enrichKafkaPayload(
      String payloadJson, String eventType, UUID outboxId, long seq, Instant occurredAt) {
    String trimmed = payloadJson == null ? "{}" : payloadJson.trim();
    if (!trimmed.startsWith("{") || trimmed.length() < 2) {
      return payloadJson;
    }
    StringBuilder prefix = new StringBuilder("{");
    if (!trimmed.contains("\"eventType\"")) {
      prefix.append("\"eventType\":\"").append(eventType).append('"');
    }
    if (!trimmed.contains("\"outboxEventId\"")) {
      if (prefix.length() > 1) {
        prefix.append(',');
      }
      prefix.append("\"outboxEventId\":\"").append(outboxId).append('"');
    }
    if (!trimmed.contains("\"sourceVersion\"")) {
      if (prefix.length() > 1) {
        prefix.append(',');
      }
      prefix.append("\"sourceVersion\":").append(seq);
    }
    if (!trimmed.contains("\"occurredAt\"")) {
      if (prefix.length() > 1) {
        prefix.append(',');
      }
      prefix.append("\"occurredAt\":\"").append(occurredAt).append('"');
    }
    if (trimmed.equals("{}")) {
      return prefix.append('}').toString();
    }
    if (prefix.length() > 1) {
      prefix.append(',');
    }
    return prefix.append(trimmed.substring(1)).toString();
  }
}
