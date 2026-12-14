package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

public interface SpringDataMembershipOperations extends Repository<CustomerGroupJpaEntity, UUID> {
  @Query(value = "SELECT COUNT(*) FROM users WHERE id = :customerId", nativeQuery = true)
  long userExists(@Param("customerId") UUID customerId);

  @Query(
      value =
          "SELECT COUNT(*) FROM customer_group_memberships "
              + "WHERE group_id = :groupId AND customer_id = :customerId",
      nativeQuery = true)
  long countMembership(@Param("groupId") UUID groupId, @Param("customerId") UUID customerId);

  @Query(
      value =
          "SELECT CAST(customer_id AS VARCHAR) FROM customer_group_memberships "
              + "WHERE group_id = :groupId",
      nativeQuery = true)
  List<String> findMemberIdsByGroupId(@Param("groupId") UUID groupId);

  @Modifying
  @Query(
      value =
          "INSERT INTO customer_group_memberships (group_id, customer_id, joined_at) "
              + "VALUES (:groupId, :customerId, :joinedAt) "
              + "ON CONFLICT (group_id, customer_id) DO NOTHING",
      nativeQuery = true)
  int insertMembership(
      @Param("groupId") UUID groupId,
      @Param("customerId") UUID customerId,
      @Param("joinedAt") Instant joinedAt);

  @Modifying
  @Query(
      value =
          "DELETE FROM customer_group_memberships "
              + "WHERE group_id = :groupId AND customer_id = :customerId",
      nativeQuery = true)
  int deleteMembership(@Param("groupId") UUID groupId, @Param("customerId") UUID customerId);

  @Modifying
  @Query(
      value =
          "UPDATE users SET eligibility_version = eligibility_version + 1, "
              + "version = version + 1, updated_at = :now "
              + "WHERE id = :customerId",
      nativeQuery = true)
  void incrementEligibilityVersion(@Param("customerId") UUID customerId, @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "UPDATE users SET eligibility_version = eligibility_version + 1, "
              + "version = version + 1, updated_at = :now "
              + "WHERE id IN (SELECT customer_id FROM customer_group_memberships "
              + "WHERE group_id = :groupId)",
      nativeQuery = true)
  int incrementEligibilityVersionForGroupMembers(
      @Param("groupId") UUID groupId, @Param("now") Instant now);

  @Query(value = "SELECT eligibility_version FROM users WHERE id = :customerId", nativeQuery = true)
  Long findEligibilityVersion(@Param("customerId") UUID customerId);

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
              + "event_type, schema_version, topic, partition_key, group_sequence, operation_id, "
              + "correlation_id, payload_json, occurred_at) "
              + "VALUES (:id, :aggregateType, :aggregateId, :aggregateVersion, :eventType, "
              + "1, 'ticketing.identity.events.v1', :partitionKey, :groupSequence, :id, :id, "
              + ":payload, :occurredAt)",
      nativeQuery = true)
  void insertOutbox(
      @Param("id") UUID id,
      @Param("aggregateType") String aggregateType,
      @Param("aggregateId") UUID aggregateId,
      @Param("aggregateVersion") long aggregateVersion,
      @Param("eventType") String eventType,
      @Param("partitionKey") String partitionKey,
      @Param("groupSequence") long groupSequence,
      @Param("payload") String payload,
      @Param("occurredAt") Instant occurredAt);
}
