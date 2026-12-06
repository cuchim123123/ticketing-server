package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class BookingOutboxJpaEntity {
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

  @Column(name = "destination_type", nullable = false, length = 16)
  private String destinationType;

  @Column(name = "topic_or_queue", nullable = false, length = 160)
  private String topicOrQueue;

  @Column(name = "partition_or_group_key", nullable = false, length = 160)
  private String partitionOrGroupKey;

  @Column(name = "operation_id")
  private UUID operationId;

  @Column(name = "correlation_id")
  private UUID correlationId;

  @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
  private String payloadJson;

  @Column(name = "occurred_at", nullable = false)
  private Instant occurredAt;

  @Column(name = "status", nullable = false, length = 32)
  private String status;

  @Column(name = "attempt_count", nullable = false)
  private int attemptCount;

  @Column(name = "next_attempt_at", nullable = false)
  private Instant nextAttemptAt;

  @Column(name = "published_at")
  private Instant publishedAt;

  @Column(name = "sequence_no", insertable = false, updatable = false)
  private Long sequenceNo;

  @Column(name = "group_sequence", nullable = false)
  private long groupSequence;

  protected BookingOutboxJpaEntity() {}

  public BookingOutboxJpaEntity(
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
      Instant occurredAt) {
    this(
        id,
        aggregateType,
        aggregateId,
        aggregateVersion,
        eventType,
        destinationType,
        topicOrQueue,
        partitionOrGroupKey,
        0L,
        operationId,
        correlationId,
        payloadJson,
        occurredAt);
  }

  public BookingOutboxJpaEntity(
      UUID id,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String destinationType,
      String topicOrQueue,
      String partitionOrGroupKey,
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
    this.destinationType = destinationType;
    this.topicOrQueue = topicOrQueue;
    this.partitionOrGroupKey = partitionOrGroupKey;
    this.groupSequence = groupSequence;
    this.operationId = operationId;
    this.correlationId = correlationId;
    this.payloadJson = payloadJson;
    this.occurredAt = occurredAt;
    this.status = "PENDING";
    this.attemptCount = 0;
    this.nextAttemptAt = occurredAt;
  }

  public UUID getId() {
    return id;
  }

  public String getEventType() {
    return eventType;
  }

  public String getDestinationType() {
    return destinationType;
  }

  public String getTopicOrQueue() {
    return topicOrQueue;
  }

  public String getPartitionOrGroupKey() {
    return partitionOrGroupKey;
  }

  public String getPayloadJson() {
    return payloadJson;
  }

  public Instant getOccurredAt() {
    return occurredAt;
  }

  public UUID getAggregateId() {
    return aggregateId;
  }

  public UUID getOperationId() {
    return operationId;
  }

  public int getAttemptCount() {
    return attemptCount;
  }

  public Instant getNextAttemptAt() {
    return nextAttemptAt;
  }

  public Instant getPublishedAt() {
    return publishedAt;
  }

  public Long getSequenceNo() {
    return sequenceNo;
  }

  public long getGroupSequence() {
    return groupSequence;
  }

  public long getAggregateVersion() {
    return aggregateVersion;
  }

  public UUID getCorrelationId() {
    return correlationId;
  }

  public void markPublished(Instant now) {
    this.status = "PUBLISHED";
    this.publishedAt = now;
  }

  public void recordFailure(Instant now) {
    this.attemptCount = this.attemptCount + 1;
    long delaySeconds = Math.min(60L, 1L << Math.min(6, this.attemptCount));
    this.nextAttemptAt = now.plusSeconds(delaySeconds);
    if (this.attemptCount >= 20) {
      this.status = "FAILED";
    }
  }
}
