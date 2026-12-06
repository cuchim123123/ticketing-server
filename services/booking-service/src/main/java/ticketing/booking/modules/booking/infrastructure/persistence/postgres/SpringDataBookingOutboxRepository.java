package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataBookingOutboxRepository
    extends JpaRepository<BookingOutboxJpaEntity, UUID> {
  List<BookingOutboxJpaEntity> findByAggregateIdOrderByOccurredAtAscSequenceNoAsc(UUID aggregateId);

  List<BookingOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);

  @Query(
      value = "SELECT MIN(occurred_at) FROM outbox_events WHERE status = 'PENDING'",
      nativeQuery = true)
  Instant findOldestPendingOccurredAt();

  @Query(
      value =
          "SELECT * FROM outbox_events "
              + "WHERE partition_or_group_key = :groupKey "
              + "AND status = 'PENDING' "
              + "AND group_sequence > :afterSeq AND group_sequence <= :maxSeq "
              + "ORDER BY group_sequence ASC LIMIT :limit",
      nativeQuery = true)
  List<BookingOutboxJpaEntity> findContiguousPendingForGroup(
      @Param("groupKey") String groupKey,
      @Param("afterSeq") long afterSeq,
      @Param("maxSeq") long maxSeq,
      @Param("limit") int limit);

  @Modifying
  @Query(
      value =
          "UPDATE outbox_events SET status = 'PUBLISHED', published_at = :now "
              + "WHERE partition_or_group_key = :groupKey "
              + "AND group_sequence > 0 AND group_sequence <= :upToSeq "
              + "AND status = 'PENDING'",
      nativeQuery = true)
  int markPublishedUpTo(
      @Param("groupKey") String groupKey,
      @Param("upToSeq") long upToSeq,
      @Param("now") Instant now);

  @Query(
      value =
          "SELECT * FROM outbox_events"
              + " WHERE status = 'PENDING' AND next_attempt_at <= :now"
              + " ORDER BY group_sequence ASC, sequence_no ASC LIMIT 25 FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<BookingOutboxJpaEntity> findClaimableBatch(@Param("now") Instant now);

  @Query(
      value =
          "SELECT * FROM outbox_events"
              + " WHERE status = 'PENDING' AND destination_type = 'SQS' AND next_attempt_at <= :now"
              + " ORDER BY group_sequence ASC, sequence_no ASC LIMIT 25 FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<BookingOutboxJpaEntity> findClaimableSqsBatch(@Param("now") Instant now);
}
