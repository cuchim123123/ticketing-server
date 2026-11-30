package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataPaymentAttemptRepository
    extends JpaRepository<PaymentAttemptJpaEntity, UUID> {
  List<PaymentAttemptJpaEntity> findByPaymentSessionIdOrderByAttemptNumberAsc(
      UUID paymentSessionId);

  List<PaymentAttemptJpaEntity> findByStatusIn(List<String> statuses);
}
