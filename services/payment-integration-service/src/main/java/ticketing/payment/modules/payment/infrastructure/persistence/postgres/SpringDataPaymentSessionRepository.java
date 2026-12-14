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

public interface SpringDataPaymentSessionRepository
    extends JpaRepository<PaymentSessionJpaEntity, UUID> {
  Optional<PaymentSessionJpaEntity> findByBookingId(UUID bookingId);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT s FROM PaymentSessionJpaEntity s WHERE s.bookingId = :bookingId")
  Optional<PaymentSessionJpaEntity> findByBookingIdForUpdate(@Param("bookingId") UUID bookingId);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT s FROM PaymentSessionJpaEntity s WHERE s.id = :id")
  Optional<PaymentSessionJpaEntity> findByIdForUpdate(@Param("id") UUID id);

  List<PaymentSessionJpaEntity> findByPerformanceId(UUID performanceId);

  List<PaymentSessionJpaEntity>
      findTop50ByInitiationGateStatusAndCollectionStatusNotAndCheckoutDeadlineBeforeOrderByCheckoutDeadlineAsc(
          String initiationGateStatus, String excludedCollectionStatus, Instant cutoff);
}
