package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class IdentityOutboxJpaEntity {
  private static final int MAX_ATTEMPTS = 10;

  @Id
  @Column(name = "id", nullable = false, updatable = false)
  private UUID id;

  @Column(name = "aggregate_id", nullable = false)
  private UUID aggregateId;

  @Column(name = "aggregate_version", nullable = false)
  private long aggregateVersion;

  @Column(name = "event_type", nullable = false, length = 128)
  private String eventType;

  @Column(name = "schema_version", nullable = false)
  private int schemaVersion;

  @Column(name = "payload", nullable = false)
  private String payload;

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

  @Column(name = "destination_type", nullable = false, length = 16)
  private String destinationType;

  @Column(name = "topic_or_queue", nullable = false, length = 160)
  private String topicOrQueue;

  @Column(name = "partition_or_group_key", length = 160)
  private String partitionOrGroupKey;

  protected IdentityOutboxJpaEntity() {}

  public IdentityOutboxJpaEntity(
      UUID id,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      int schemaVersion,
      String payload,
      Instant occurredAt) {
    this.id = id;
    this.aggregateId = aggregateId;
    this.aggregateVersion = aggregateVersion;
    this.eventType = eventType;
    this.schemaVersion = schemaVersion;
    this.payload = payload;
    this.occurredAt = occurredAt;
    this.status = "PENDING";
    this.attemptCount = 0;
    this.nextAttemptAt = occurredAt;
    this.destinationType = "KAFKA";
    this.topicOrQueue = "ticketing.identity.events.v1";
    this.partitionOrGroupKey = aggregateId.toString();
  }

  public UUID getId() {
    return id;
  }

  public String getEventType() {
    return eventType;
  }

  public String getStatus() {
    return status;
  }

  public UUID getAggregateId() {
    return aggregateId;
  }

  public String getPayload() {
    return payload;
  }

  public Instant getOccurredAt() {
    return occurredAt;
  }

  public int getAttemptCount() {
    return attemptCount;
  }

  public String getDestinationType() {
    return destinationType;
  }

  public String getPartitionOrGroupKey() {
    return partitionOrGroupKey;
  }

  public void markPublished(Instant now) {
    this.status = "PUBLISHED";
    this.publishedAt = now;
  }

  public void recordFailure(Instant now) {
    this.attemptCount++;
    if (this.attemptCount >= MAX_ATTEMPTS) {
      this.status = "FAILED";
      this.nextAttemptAt = now;
      return;
    }
    long backoffSeconds = Math.min(300L, 1L << Math.min(8, this.attemptCount));
    this.nextAttemptAt = now.plusSeconds(backoffSeconds);
  }
}
