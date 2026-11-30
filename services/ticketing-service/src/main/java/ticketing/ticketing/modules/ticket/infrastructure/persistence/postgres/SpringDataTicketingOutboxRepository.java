package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataTicketingOutboxRepository
    extends JpaRepository<TicketingOutboxJpaEntity, UUID> {
  List<TicketingOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);
}
