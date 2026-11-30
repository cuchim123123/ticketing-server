package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataRoleRepository extends JpaRepository<RoleJpaEntity, UUID> {
  List<RoleJpaEntity> findByCodeIn(Collection<String> codes);
}
