package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataPaymentInboxDeadLetterRepository
    extends JpaRepository<PaymentInboxDeadLetterJpaEntity, UUID> {
  List<PaymentInboxDeadLetterJpaEntity> findByGroupKeyOrderByStageOrderAsc(String groupKey);
}
