package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCancellationIntentRepository
    extends JpaRepository<CancellationIntentJpaEntity, UUID> {
  Optional<CancellationIntentJpaEntity> findByBookingId(UUID bookingId);

  void deleteByBookingId(UUID bookingId);
}
