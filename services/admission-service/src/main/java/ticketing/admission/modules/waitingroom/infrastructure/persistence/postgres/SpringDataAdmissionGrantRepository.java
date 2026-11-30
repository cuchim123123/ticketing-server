package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataAdmissionGrantRepository
    extends JpaRepository<AdmissionGrantJpaEntity, UUID> {
  long countByCampaignIdAndStatusAndExpiresAtAfter(UUID campaignId, String status, Instant now);

  Optional<AdmissionGrantJpaEntity> findFirstByQueueEntryIdOrderByIssuedAtDesc(UUID queueEntryId);
}
