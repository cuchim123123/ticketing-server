package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataIdentityOutboxRepository
    extends JpaRepository<IdentityOutboxJpaEntity, UUID> {
  List<IdentityOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);
}
