package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataUserRepository extends JpaRepository<UserJpaEntity, UUID> {
  boolean existsByNormalizedEmail(String normalizedEmail);

  Optional<UserJpaEntity> findByNormalizedEmail(String normalizedEmail);
}
