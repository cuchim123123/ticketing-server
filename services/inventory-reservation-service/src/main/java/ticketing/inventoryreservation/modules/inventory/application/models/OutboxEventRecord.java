package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record OutboxEventRecord(
    UUID eventId,
    String topic,
    String partitionKey,
    String eventType,
    UUID aggregateId,
    long epoch,
    long sequence,
    String payloadJson,
    Instant occurredAt) {
  public OutboxEventRecord {
    Objects.requireNonNull(eventId, "eventId required");
    Objects.requireNonNull(topic, "topic required");
    Objects.requireNonNull(partitionKey, "partitionKey required");
    Objects.requireNonNull(eventType, "eventType required");
    Objects.requireNonNull(aggregateId, "aggregateId required");
    Objects.requireNonNull(payloadJson, "payloadJson required");
    Objects.requireNonNull(occurredAt, "occurredAt required");
  }
}
