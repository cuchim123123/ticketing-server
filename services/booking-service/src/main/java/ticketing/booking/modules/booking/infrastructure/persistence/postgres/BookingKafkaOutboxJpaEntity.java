package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "kafka_outbox_events")
public class BookingKafkaOutboxJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "aggregate_type", nullable = false, length = 64)
  private String aggregateType;

  @Column(name = "aggregate_id", nullable = false)
  private UUID aggregateId;

  @Column(name = "aggregate_version", nullable = false)
  private long aggregateVersion;

  @Column(name = "event_type", nullable = false, length = 128)
  private String eventType;

  @Column(name = "schema_version", nullable = false)
  private int schemaVersion;

  @Column(name = "topic", nullable = false, length = 160)
  private String topic;

  @Column(name = "partition_key", nullable = false, length = 160)
  private String partitionKey;

  @Column(name = "group_sequence", nullable = false)
  private long groupSequence;

  @Column(name = "operation_id")
  private UUID operationId;

  @Column(name = "correlation_id")
  private UUID correlationId;

  @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
  private String payloadJson;

  @Column(name = "occurred_at", nullable = false)
  private Instant occurredAt;

  @Column(name = "published_at")
  private Instant publishedAt;

  protected BookingKafkaOutboxJpaEntity() {}

  public BookingKafkaOutboxJpaEntity(
      UUID id,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String topic,
      String partitionKey,
      long groupSequence,
      UUID operationId,
      UUID correlationId,
      String payloadJson,
      Instant occurredAt) {
    this.id = id;
    this.aggregateType = aggregateType;
    this.aggregateId = aggregateId;
    this.aggregateVersion = aggregateVersion;
    this.eventType = eventType;
    this.schemaVersion = 1;
    this.topic = topic;
    this.partitionKey = partitionKey;
    this.groupSequence = groupSequence;
    this.operationId = operationId;
    this.correlationId = correlationId;
    this.payloadJson = payloadJson;
    this.occurredAt = occurredAt;
  }

  public UUID getId() {
    return id;
  }

  public String getAggregateType() {
    return aggregateType;
  }

  public UUID getAggregateId() {
    return aggregateId;
  }

  public long getAggregateVersion() {
    return aggregateVersion;
  }

  public String getEventType() {
    return eventType;
  }

  public String getTopic() {
    return topic;
  }

  public String getPartitionKey() {
    return partitionKey;
  }

  public long getGroupSequence() {
    return groupSequence;
  }

  public UUID getOperationId() {
    return operationId;
  }

  public UUID getCorrelationId() {
    return correlationId;
  }

  public String getPayloadJson() {
    return payloadJson;
  }

  public Instant getOccurredAt() {
    return occurredAt;
  }

  public Instant getPublishedAt() {
    return publishedAt;
  }

  public void markPublished(Instant now) {
    this.publishedAt = now;
  }
}
