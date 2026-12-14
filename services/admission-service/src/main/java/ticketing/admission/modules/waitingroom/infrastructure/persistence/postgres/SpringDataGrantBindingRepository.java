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

public interface SpringDataGrantBindingRepository
    extends JpaRepository<GrantBindingJpaEntity, UUID> {
  Optional<GrantBindingJpaEntity> findFirstByGrantIdAndStatusIn(
      UUID grantId, Collection<String> statuses);

  Optional<GrantBindingJpaEntity> findByGrantIdAndBindingGeneration(
      UUID grantId, long bindingGeneration);

  Optional<GrantBindingJpaEntity> findFirstByGrantIdOrderByBindingGenerationDesc(UUID grantId);

  @Query(
      "SELECT COALESCE(MAX(b.bindingGeneration), 0) FROM GrantBindingJpaEntity b WHERE b.grantId = :grantId")
  long findMaxBindingGeneration(@Param("grantId") UUID grantId);

  List<GrantBindingJpaEntity> findByRevokePendingTrueOrderByUpdatedAtAsc(Pageable pageable);

  @Modifying
  @Query(
      "UPDATE GrantBindingJpaEntity b SET b.status = 'REVOKED', b.revokePending = true,"
          + " b.updatedAt = :now"
          + " WHERE b.grantId IN :grantIds"
          + " AND b.status IN ('PREPARING', 'INSTALLED', 'ACTIVE', 'REVOKING')")
  int markBindingsRevokePendingByGrantIds(
      @Param("grantIds") Collection<UUID> grantIds, @Param("now") Instant now);

  @Modifying
  @Query(
      value =
          "UPDATE grant_bindings SET status = 'REVOKED', revoke_pending = TRUE, updated_at = :now"
              + " WHERE grant_id IN (SELECT id FROM admission_grants WHERE campaign_id = :campaignId)"
              + " AND status IN ('PREPARING', 'INSTALLED', 'ACTIVE', 'REVOKING')",
      nativeQuery = true)
  int markBindingsRevokePendingForCampaign(
      @Param("campaignId") UUID campaignId, @Param("now") Instant now);

  @Modifying
  @Query(
      "UPDATE GrantBindingJpaEntity b SET b.revokePending = false, b.updatedAt = :now"
          + " WHERE b.id = :id")
  int clearRevokePending(@Param("id") UUID id, @Param("now") Instant now);
}
