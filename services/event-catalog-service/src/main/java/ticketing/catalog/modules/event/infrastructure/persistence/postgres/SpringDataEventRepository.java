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

  @Modifying
  @Query(
      value =
          "INSERT INTO outbox_events (id, aggregate_type, aggregate_id, aggregate_version, "
              + "event_type, schema_version, destination_type, topic_or_queue, "
              + "partition_or_group_key, payload_json, occurred_at, status, attempt_count, "
              + "next_attempt_at) "
              + "VALUES (:id, 'Event', :aggregateId, :aggregateVersion, :eventType, 1, 'KAFKA', "
              + "'catalog.events', :partitionKey, :payloadJson, :occurredAt, 'PENDING', 0, "
              + ":occurredAt)",
      nativeQuery = true)
  void insertEventOutbox(
      @Param("id") UUID id,
      @Param("aggregateId") UUID aggregateId,
      @Param("aggregateVersion") long aggregateVersion,
      @Param("eventType") String eventType,
      @Param("partitionKey") String partitionKey,
      @Param("payloadJson") String payloadJson,
      @Param("occurredAt") Instant occurredAt);
}
