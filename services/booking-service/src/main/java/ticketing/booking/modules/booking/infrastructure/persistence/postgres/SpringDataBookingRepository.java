package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataBookingRepository extends JpaRepository<BookingJpaEntity, UUID> {
  Optional<BookingJpaEntity> findByReservationId(UUID reservationId);

  List<BookingJpaEntity> findByPerformanceId(UUID performanceId);

  List<BookingJpaEntity> findByCustomerIdOrderByCreatedAtDesc(UUID customerId);
}
