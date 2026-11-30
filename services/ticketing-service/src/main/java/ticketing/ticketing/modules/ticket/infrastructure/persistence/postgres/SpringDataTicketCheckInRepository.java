package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataTicketCheckInRepository
    extends JpaRepository<TicketCheckInJpaEntity, UUID> {}
