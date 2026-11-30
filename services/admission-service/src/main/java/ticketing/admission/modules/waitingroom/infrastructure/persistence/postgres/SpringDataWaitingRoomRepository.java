package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataWaitingRoomRepository
    extends JpaRepository<WaitingRoomJpaEntity, UUID> {}
