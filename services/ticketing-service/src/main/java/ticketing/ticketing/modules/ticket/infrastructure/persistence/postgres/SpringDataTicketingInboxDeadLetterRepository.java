package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataTicketingInboxDeadLetterRepository
    extends JpaRepository<TicketingInboxDeadLetterJpaEntity, UUID> {
  List<TicketingInboxDeadLetterJpaEntity> findByGroupKeyOrderByStageOrderAsc(String groupKey);
}
