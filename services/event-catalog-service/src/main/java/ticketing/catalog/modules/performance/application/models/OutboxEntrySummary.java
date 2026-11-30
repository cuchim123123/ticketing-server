package ticketing.catalog.modules.performance.application.models;

import java.time.Instant;
import java.util.UUID;

public record OutboxEntrySummary(
    UUID id,
    String eventType,
    String destinationType,
    String topicOrQueue,
    String partitionOrGroupKey,
    UUID operationId,
    String payloadJson,
    String status,
    Instant occurredAt) {}
