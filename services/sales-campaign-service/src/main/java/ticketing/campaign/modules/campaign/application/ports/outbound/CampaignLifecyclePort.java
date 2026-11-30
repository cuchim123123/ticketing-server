package ticketing.campaign.modules.campaign.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import ticketing.campaign.modules.campaign.application.models.CampaignOutboxSummary;

public interface CampaignLifecyclePort {
  boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now);

  void enqueueOutbox(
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
      Instant now);

  void recordBarrierAck(
      UUID campaignId, long revision, String participant, UUID operationId, Instant now);

  Set<String> findAcknowledgedParticipants(UUID campaignId, long revision);

  List<CampaignOutboxSummary> listOutboxEventsForAggregate(UUID aggregateId);
}
