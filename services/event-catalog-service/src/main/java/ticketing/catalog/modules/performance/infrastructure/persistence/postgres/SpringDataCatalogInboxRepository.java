package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCatalogInboxRepository
    extends JpaRepository<CatalogInboxJpaEntity, UUID> {}
