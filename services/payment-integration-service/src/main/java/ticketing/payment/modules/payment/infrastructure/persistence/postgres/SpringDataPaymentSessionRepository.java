package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataPaymentSessionRepository
    extends JpaRepository<PaymentSessionJpaEntity, UUID> {
  Optional<PaymentSessionJpaEntity> findByBookingId(UUID bookingId);

  List<PaymentSessionJpaEntity> findByPerformanceId(UUID performanceId);
}
