package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataTicketingOutboxRepository
    extends JpaRepository<TicketingOutboxJpaEntity, UUID> {
  List<TicketingOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);

  @Query(
      value =
          "SELECT * FROM outbox_events WHERE status = 'PENDING' AND next_attempt_at <= :now "
              + "ORDER BY occurred_at ASC LIMIT :limit FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<TicketingOutboxJpaEntity> findClaimableBatch(
      @Param("now") Instant now, @Param("limit") int limit);

  @Query(
      value =
          "SELECT * FROM outbox_events WHERE status = 'PENDING' AND destination_type = 'SQS' "
              + "AND next_attempt_at <= :now ORDER BY occurred_at ASC LIMIT :limit "
              + "FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<TicketingOutboxJpaEntity> findClaimableSqsBatch(
      @Param("now") Instant now, @Param("limit") int limit);
}
