package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataBookingInboxDeadLetterRepository
    extends JpaRepository<BookingInboxDeadLetterJpaEntity, UUID> {
  List<BookingInboxDeadLetterJpaEntity> findByGroupKeyOrderByStageOrderAsc(String groupKey);
}
