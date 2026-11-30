package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCustomerGroupRepository
    extends JpaRepository<CustomerGroupJpaEntity, UUID> {
  boolean existsByName(String name);
}
