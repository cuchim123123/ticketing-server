package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataRefundOperationRepository
    extends JpaRepository<RefundOperationJpaEntity, UUID> {
  Optional<RefundOperationJpaEntity> findByIdempotencyKey(String idempotencyKey);

  List<RefundOperationJpaEntity> findByPaymentSessionId(UUID paymentSessionId);

  List<RefundOperationJpaEntity> findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(
      List<String> statuses, Instant updatedBefore);
}
