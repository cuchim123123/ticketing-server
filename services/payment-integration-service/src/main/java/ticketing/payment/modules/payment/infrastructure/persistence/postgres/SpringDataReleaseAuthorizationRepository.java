package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataReleaseAuthorizationRepository
    extends JpaRepository<ReleaseAuthorizationJpaEntity, UUID> {
  Optional<ReleaseAuthorizationJpaEntity> findByBookingId(UUID bookingId);
}
