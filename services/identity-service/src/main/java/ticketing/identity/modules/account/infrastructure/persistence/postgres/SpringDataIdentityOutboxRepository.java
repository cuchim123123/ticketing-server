package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataIdentityOutboxRepository
    extends JpaRepository<IdentityOutboxJpaEntity, UUID> {}
