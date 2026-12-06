package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataAdmissionInboxDeadLetterRepository
    extends JpaRepository<AdmissionInboxDeadLetterJpaEntity, UUID> {
  List<AdmissionInboxDeadLetterJpaEntity> findByGroupKeyOrderByStageOrderAsc(String groupKey);
}
