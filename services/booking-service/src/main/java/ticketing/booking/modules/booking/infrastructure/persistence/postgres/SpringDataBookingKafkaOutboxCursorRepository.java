package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataBookingKafkaOutboxCursorRepository
    extends JpaRepository<BookingKafkaOutboxCursorJpaEntity, String> {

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
  long allocateNextSequence(@Param("groupKey") String groupKey, @Param("now") Instant now);

  @Query(
      value =
          "UPDATE kafka_outbox_cursors c "
              + "SET lease_owner = :owner, lease_until = :leaseUntil, fence_token = c.fence_token + 1 "
              + "WHERE c.group_key IN ("
              + "  SELECT group_key FROM kafka_outbox_cursors "
              + "  WHERE last_published_seq < last_issued_seq "
              + "    AND quarantined = FALSE "
              + "    AND next_attempt_at <= :now "
              + "    AND (lease_until IS NULL OR lease_until <= :now) "
              + "  ORDER BY next_attempt_at ASC, group_key ASC "
              + "  LIMIT :limit "
              + "  FOR UPDATE SKIP LOCKED"
              + ") "
              + "RETURNING *",
      nativeQuery = true)
  List<BookingKafkaOutboxCursorJpaEntity> claimReadyGroups(
      @Param("owner") String owner,
      @Param("now") Instant now,
      @Param("leaseUntil") Instant leaseUntil,
      @Param("limit") int limit);

  @Modifying
  @Query(
      value =
          "UPDATE kafka_outbox_cursors "
              + "SET last_published_seq = GREATEST(last_published_seq, :ackedSeq), "
              + "    attempt_count = 0, "
              + "    last_error = NULL, "
              + "    next_attempt_at = :now, "
              + "    lease_owner = NULL, "
              + "    lease_until = NULL "
              + "WHERE group_key = :groupKey AND fence_token = :fenceToken",
      nativeQuery = true)
  int completeGroupBatch(
      @Param("groupKey") String groupKey,
      @Param("fenceToken") long fenceToken,
      @Param("ackedSeq") long ackedSeq,
      @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "UPDATE kafka_outbox_cursors "
              + "SET last_published_seq = GREATEST(last_published_seq, :ackedSeq), "
              + "    attempt_count = attempt_count + 1, "
              + "    last_error = :lastError, "
              + "    next_attempt_at = :nextAttemptAt, "
              + "    quarantined = CASE WHEN attempt_count + 1 >= :maxAttempts THEN TRUE ELSE FALSE END, "
              + "    lease_owner = NULL, "
              + "    lease_until = NULL "
              + "WHERE group_key = :groupKey AND fence_token = :fenceToken",
      nativeQuery = true)
  int recordGroupFailure(
      @Param("groupKey") String groupKey,
      @Param("fenceToken") long fenceToken,
      @Param("ackedSeq") long ackedSeq,
      @Param("nextAttemptAt") Instant nextAttemptAt,
      @Param("lastError") String lastError,
      @Param("maxAttempts") int maxAttempts);
}
