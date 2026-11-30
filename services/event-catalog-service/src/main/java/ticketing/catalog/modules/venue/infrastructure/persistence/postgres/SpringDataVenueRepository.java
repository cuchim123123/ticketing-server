package ticketing.catalog.modules.venue.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataVenueRepository extends JpaRepository<VenueJpaEntity, UUID> {}
