package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataRefundOperationRepository
    extends JpaRepository<RefundOperationJpaEntity, UUID> {
  Optional<RefundOperationJpaEntity> findByIdempotencyKey(String idempotencyKey);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT r FROM RefundOperationJpaEntity r WHERE r.idempotencyKey = :idempotencyKey")
  Optional<RefundOperationJpaEntity> findByIdempotencyKeyForUpdate(
      @Param("idempotencyKey") String idempotencyKey);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT r FROM RefundOperationJpaEntity r WHERE r.id = :id")
  Optional<RefundOperationJpaEntity> findByIdForUpdate(@Param("id") UUID id);

  List<RefundOperationJpaEntity> findByPaymentSessionId(UUID paymentSessionId);

  List<RefundOperationJpaEntity> findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(
      List<String> statuses, Instant updatedBefore);
}
