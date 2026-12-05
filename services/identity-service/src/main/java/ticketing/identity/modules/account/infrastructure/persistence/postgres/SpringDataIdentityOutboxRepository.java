package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataIdentityOutboxRepository
    extends JpaRepository<IdentityOutboxJpaEntity, UUID> {
  List<IdentityOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);

  @Query(
      value =
          "SELECT * FROM outbox_events "
              + "WHERE status = 'PENDING' AND next_attempt_at <= :now "
              + "ORDER BY occurred_at ASC LIMIT 25 FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<IdentityOutboxJpaEntity> findClaimableBatch(@Param("now") Instant now);
}
