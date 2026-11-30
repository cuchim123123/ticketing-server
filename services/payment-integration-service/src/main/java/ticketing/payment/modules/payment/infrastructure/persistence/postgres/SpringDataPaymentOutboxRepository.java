package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataPaymentOutboxRepository
    extends JpaRepository<PaymentOutboxJpaEntity, UUID> {
  List<PaymentOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);
}
