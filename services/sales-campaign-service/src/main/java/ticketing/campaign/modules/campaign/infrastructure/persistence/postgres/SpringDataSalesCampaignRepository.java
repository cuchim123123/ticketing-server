package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataSalesCampaignRepository
    extends JpaRepository<SalesCampaignJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT c FROM SalesCampaignJpaEntity c WHERE c.id = :id")
  Optional<SalesCampaignJpaEntity> findByIdForUpdate(@Param("id") UUID id);

  List<SalesCampaignJpaEntity> findByEventIdOrderByStartsAtAsc(UUID eventId);

  @Query(
      value =
          "SELECT CAST(customer_group_id AS VARCHAR(36))"
              + " FROM campaign_eligible_groups WHERE campaign_id = :id",
      nativeQuery = true)
  List<String> findEligibleGroupIds(@Param("id") UUID campaignId);

  @Modifying
  @Query(value = "DELETE FROM campaign_eligible_groups WHERE campaign_id = :id", nativeQuery = true)
  void deleteEligibleGroups(@Param("id") UUID campaignId);

  @Modifying
  @Query(
      value =
          "INSERT INTO campaign_eligible_groups (campaign_id, customer_group_id)"
              + " VALUES (:campaignId, :groupId)",
      nativeQuery = true)
  void insertEligibleGroup(@Param("campaignId") UUID campaignId, @Param("groupId") UUID groupId);
}
