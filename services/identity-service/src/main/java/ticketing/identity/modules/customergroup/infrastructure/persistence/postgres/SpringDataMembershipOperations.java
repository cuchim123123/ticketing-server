package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

public interface SpringDataMembershipOperations extends Repository<CustomerGroupJpaEntity, UUID> {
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
              + "VALUES (:groupId, :customerId, :joinedAt)",
      nativeQuery = true)
  void insertMembership(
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

  @Query(value = "SELECT eligibility_version FROM users WHERE id = :customerId", nativeQuery = true)
  Long findEligibilityVersion(@Param("customerId") UUID customerId);

  @Modifying
  @Query(
      value =
          "INSERT INTO outbox_events (id, aggregate_id, aggregate_version, event_type, "
              + "schema_version, payload, occurred_at, status, attempt_count, next_attempt_at, "
              + "destination_type, topic_or_queue, partition_or_group_key) "
              + "VALUES (:id, :aggregateId, :aggregateVersion, :eventType, "
              + "1, :payload, :occurredAt, 'PENDING', 0, :occurredAt, "
              + "'KAFKA', 'ticketing.identity.events.v1', CAST(:aggregateId AS VARCHAR))",
      nativeQuery = true)
  void insertOutbox(
      @Param("id") UUID id,
      @Param("aggregateId") UUID aggregateId,
      @Param("aggregateVersion") long aggregateVersion,
      @Param("eventType") String eventType,
      @Param("payload") String payload,
      @Param("occurredAt") Instant occurredAt);
}
