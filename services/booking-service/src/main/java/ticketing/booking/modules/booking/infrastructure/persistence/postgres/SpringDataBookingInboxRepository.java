package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataBookingInboxRepository
    extends JpaRepository<BookingInboxJpaEntity, UUID> {}
