package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataAdmissionInboxRepository
    extends JpaRepository<AdmissionInboxJpaEntity, UUID> {}
