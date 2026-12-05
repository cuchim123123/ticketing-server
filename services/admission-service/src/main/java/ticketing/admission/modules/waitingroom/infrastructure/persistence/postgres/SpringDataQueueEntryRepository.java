package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataQueueEntryRepository extends JpaRepository<QueueEntryJpaEntity, UUID> {
  Optional<QueueEntryJpaEntity> findFirstByCampaignIdAndCustomerIdAndStatusIn(
      UUID campaignId, UUID customerId, Collection<String> statuses);

  List<QueueEntryJpaEntity> findByCampaignIdAndPrequeueMemberTrueAndAssignedRankIsNull(
      UUID campaignId);

  List<QueueEntryJpaEntity> findByCampaignIdAndStatusOrderByAssignedRankAscJoinedAtAsc(
      UUID campaignId, String status, Pageable pageable);

  long countByCampaignIdAndStatus(UUID campaignId, String status);

  long countByCampaignIdAndStatusAndAssignedRankLessThan(
      UUID campaignId, String status, long assignedRank);

  @Query(
      "SELECT COALESCE(MAX(e.assignedRank), 0) FROM QueueEntryJpaEntity e WHERE e.campaignId = :campaignId")
  long findMaxAssignedRank(@Param("campaignId") UUID campaignId);

  @Modifying
  @Query(
      "UPDATE QueueEntryJpaEntity e SET e.status = 'REVOKED', e.updatedAt = :now"
          + " WHERE e.campaignId = :campaignId AND e.status IN ('WAITING', 'GRANTED')")
  int revokeActiveEntriesForCampaign(
      @Param("campaignId") UUID campaignId, @Param("now") Instant now);

  @Modifying
  @Query(
      "UPDATE QueueEntryJpaEntity e SET e.status = 'EXPIRED', e.updatedAt = :now"
          + " WHERE e.id IN :entryIds AND e.status = 'GRANTED'")
  int expireEntriesByIds(@Param("entryIds") Collection<UUID> entryIds, @Param("now") Instant now);
}
