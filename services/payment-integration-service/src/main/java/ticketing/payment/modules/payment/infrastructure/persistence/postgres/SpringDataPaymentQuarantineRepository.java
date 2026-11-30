package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataPaymentQuarantineRepository
    extends JpaRepository<PaymentQuarantineJpaEntity, UUID> {
  List<PaymentQuarantineJpaEntity> findAllByOrderByCreatedAtDesc();
}
