package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataQueueEntryRepository extends JpaRepository<QueueEntryJpaEntity, UUID> {
  Optional<QueueEntryJpaEntity> findFirstByCampaignIdAndCustomerIdAndStatusIn(
      UUID campaignId, UUID customerId, Collection<String> statuses);

  List<QueueEntryJpaEntity> findByCampaignIdAndPrequeueMemberTrueAndAssignedRankIsNull(
      UUID campaignId);

  List<QueueEntryJpaEntity> findByCampaignIdAndStatusOrderByAssignedRankAscJoinedAtAsc(
      UUID campaignId, String status);

  long countByCampaignIdAndStatus(UUID campaignId, String status);

  long countByCampaignIdAndStatusAndAssignedRankLessThan(
      UUID campaignId, String status, long assignedRank);

  @Query(
      "SELECT COALESCE(MAX(e.assignedRank), 0) FROM QueueEntryJpaEntity e WHERE e.campaignId = :campaignId")
  long findMaxAssignedRank(@Param("campaignId") UUID campaignId);
}
