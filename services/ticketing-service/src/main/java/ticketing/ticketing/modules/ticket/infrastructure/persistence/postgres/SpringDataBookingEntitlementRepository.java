package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataBookingEntitlementRepository
    extends JpaRepository<BookingEntitlementJpaEntity, UUID> {
  List<BookingEntitlementJpaEntity> findByPerformanceId(UUID performanceId);
}
