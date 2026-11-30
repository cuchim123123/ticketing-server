package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

public interface SpringDataCustomerGroupReadOperations
    extends Repository<CustomerGroupJpaEntity, UUID> {
  @Query(
      value =
          "SELECT CAST(id AS VARCHAR(36)), name, description, status, version"
              + " FROM customer_groups ORDER BY created_at ASC",
      nativeQuery = true)
  List<Object[]> findAllGroupRows();
}
