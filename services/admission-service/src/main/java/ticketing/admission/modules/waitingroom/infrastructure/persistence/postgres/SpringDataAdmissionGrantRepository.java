package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataAdmissionGrantRepository
    extends JpaRepository<AdmissionGrantJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT g FROM AdmissionGrantJpaEntity g WHERE g.id = :id")
  Optional<AdmissionGrantJpaEntity> findByIdForUpdate(@Param("id") UUID id);

  long countByCampaignIdAndStatusAndExpiresAtAfter(UUID campaignId, String status, Instant now);

  long countByStatusAndExpiresAtAfter(String status, Instant now);

  Optional<AdmissionGrantJpaEntity> findFirstByQueueEntryIdOrderByIssuedAtDesc(UUID queueEntryId);

  @Modifying
  @Query(
      "UPDATE AdmissionGrantJpaEntity g SET g.status = 'REVOKED'"
          + " WHERE g.campaignId = :campaignId AND g.status = 'ISSUED'")
  int revokeActiveGrantsForCampaign(@Param("campaignId") UUID campaignId);

  @Query(
      "SELECT g FROM AdmissionGrantJpaEntity g"
          + " WHERE g.status = 'ISSUED' AND g.expiresAt <= :now"
          + " ORDER BY g.expiresAt ASC")
  List<AdmissionGrantJpaEntity> findExpiredGrants(@Param("now") Instant now, Pageable pageable);
}
