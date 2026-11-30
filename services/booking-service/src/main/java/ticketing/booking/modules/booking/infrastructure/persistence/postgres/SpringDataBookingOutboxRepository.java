package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataBookingOutboxRepository
    extends JpaRepository<BookingOutboxJpaEntity, UUID> {
  List<BookingOutboxJpaEntity> findByAggregateIdOrderByOccurredAtAsc(UUID aggregateId);

  List<BookingOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);
}
