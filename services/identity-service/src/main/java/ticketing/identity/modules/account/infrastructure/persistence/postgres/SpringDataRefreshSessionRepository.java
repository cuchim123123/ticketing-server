package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataRefreshSessionRepository
    extends JpaRepository<RefreshSessionJpaEntity, UUID> {
  Optional<RefreshSessionJpaEntity> findByTokenHash(String tokenHash);
}
