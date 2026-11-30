package ticketing.campaign.modules.campaign.application.models;

import java.time.Instant;
import java.util.UUID;

public record CampaignOutboxSummary(
    UUID id,
    String eventType,
    String destinationType,
    String topicOrQueue,
    String partitionOrGroupKey,
    UUID operationId,
    String payloadJson,
    String status,
    Instant occurredAt) {}
