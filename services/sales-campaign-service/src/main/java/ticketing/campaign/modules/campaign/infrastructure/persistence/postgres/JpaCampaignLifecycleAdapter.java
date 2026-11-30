package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.campaign.modules.campaign.application.models.CampaignOutboxSummary;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignLifecyclePort;

public final class JpaCampaignLifecycleAdapter implements CampaignLifecyclePort {
  private final SpringDataCampaignOutboxRepository outboxRepository;
  private final SpringDataCampaignInboxRepository inboxRepository;
  private final SpringDataCampaignBarrierRepository barrierRepository;

  public JpaCampaignLifecycleAdapter(
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignBarrierRepository barrierRepository) {
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.barrierRepository =
        Objects.requireNonNull(barrierRepository, "barrierRepository required");
  }

  @Override
  public boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    if (inboxRepository.existsById(messageId)) {
      return false;
    }
    inboxRepository.saveAndFlush(
        new CampaignInboxJpaEntity(messageId, producer, operationId, messageType, now));
    return true;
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
    return outboxRepository.findByAggregateIdOrderByOccurredAtAsc(aggregateId).stream()
        .map(
            row ->
                new CampaignOutboxSummary(
                    row.getId(),
                    row.getEventType(),
                    row.getDestinationType(),
                    row.getTopicOrQueue(),
                    row.getPartitionOrGroupKey(),
                    row.getOperationId(),
                    row.getPayloadJson(),
                    row.getStatus(),
                    row.getOccurredAt()))
        .toList();
  }
}
