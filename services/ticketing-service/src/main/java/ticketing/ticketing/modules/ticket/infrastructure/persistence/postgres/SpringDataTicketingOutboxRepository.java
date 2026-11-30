package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataTicketingOutboxRepository
    extends JpaRepository<TicketingOutboxJpaEntity, UUID> {}
