package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataCampaignOutboxRepository
    extends JpaRepository<CampaignOutboxJpaEntity, UUID> {
  List<CampaignOutboxJpaEntity> findByAggregateIdOrderByOccurredAtAsc(UUID aggregateId);

  List<CampaignOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);

  @Query(
      value =
          "SELECT * FROM outbox_events"
              + " WHERE status = 'PENDING' AND next_attempt_at <= :now"
              + " ORDER BY occurred_at ASC LIMIT 25 FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<CampaignOutboxJpaEntity> findClaimableBatch(@Param("now") Instant now);

  @Query(
      value =
          "SELECT * FROM outbox_events"
              + " WHERE status = 'PENDING' AND destination_type = 'SQS' AND next_attempt_at <= :now"
              + " ORDER BY occurred_at ASC LIMIT 25 FOR UPDATE SKIP LOCKED",
      nativeQuery = true)
  List<CampaignOutboxJpaEntity> findClaimableSqsBatch(@Param("now") Instant now);
}
