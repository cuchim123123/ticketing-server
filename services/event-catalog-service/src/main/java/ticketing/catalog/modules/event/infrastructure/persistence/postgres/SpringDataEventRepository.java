package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataEventRepository extends JpaRepository<EventJpaEntity, UUID> {
  boolean existsBySlug(String slug);

  boolean existsBySlugAndIdNot(String slug, UUID id);

  List<EventJpaEntity> findByStatusOrderByCreatedAtDesc(String status);

  List<EventJpaEntity> findAllByOrderByCreatedAtDesc();

  @Query(
      value =
          "INSERT INTO kafka_outbox_cursors "
              + "(group_key, last_issued_seq, last_published_seq, next_attempt_at, attempt_count, quarantined, fence_token) "
              + "VALUES (:groupKey, 1, 0, :now, 0, FALSE, 0) "
              + "ON CONFLICT (group_key) DO UPDATE "
              + "SET last_issued_seq = kafka_outbox_cursors.last_issued_seq + 1, "
              + "    next_attempt_at = LEAST(kafka_outbox_cursors.next_attempt_at, EXCLUDED.next_attempt_at) "
              + "RETURNING last_issued_seq",
      nativeQuery = true)
  long allocateKafkaOutboxSequence(@Param("groupKey") String groupKey, @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "INSERT INTO kafka_outbox_events (id, aggregate_type, aggregate_id, aggregate_version, "
              + "event_type, schema_version, topic, partition_key, group_sequence, payload_json, "
              + "occurred_at) "
              + "VALUES (:id, 'Event', :aggregateId, :aggregateVersion, :eventType, 1, "
              + "'ticketing.catalog.events.v1', :partitionKey, :groupSequence, :payloadJson, "
              + ":occurredAt)",
      nativeQuery = true)
  void insertEventOutbox(
      @Param("id") UUID id,
      @Param("aggregateId") UUID aggregateId,
      @Param("aggregateVersion") long aggregateVersion,
      @Param("eventType") String eventType,
      @Param("partitionKey") String partitionKey,
      @Param("groupSequence") long groupSequence,
      @Param("payloadJson") String payloadJson,
      @Param("occurredAt") Instant occurredAt);
}
