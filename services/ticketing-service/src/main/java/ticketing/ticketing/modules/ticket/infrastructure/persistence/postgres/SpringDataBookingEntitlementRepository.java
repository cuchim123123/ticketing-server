package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataBookingEntitlementRepository
    extends JpaRepository<BookingEntitlementJpaEntity, UUID> {
  List<BookingEntitlementJpaEntity> findByPerformanceId(UUID performanceId);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT e FROM BookingEntitlementJpaEntity e WHERE e.bookingId = :bookingId")
  Optional<BookingEntitlementJpaEntity> findByIdForUpdate(@Param("bookingId") UUID bookingId);

  @Query(
      "SELECT e FROM BookingEntitlementJpaEntity e "
          + "WHERE e.availabilityStatus = 'CREATED' AND e.entitlementStatus = 'ACTIVE' "
          + "AND e.updatedAt <= :cutoff ORDER BY e.updatedAt ASC")
  List<BookingEntitlementJpaEntity> findStaleCreated(
      @Param("cutoff") Instant cutoff, Pageable pageable);

  @Modifying(clearAutomatically = true, flushAutomatically = true)
  @Query(
      "UPDATE BookingEntitlementJpaEntity e "
          + "SET e.entitlementStatus = 'BLOCKED', e.availabilityStatus = 'BLOCKED', "
          + "e.blockedReason = :reason, e.updatedAt = :now, e.version = e.version + 1 "
          + "WHERE e.performanceId = :performanceId AND e.entitlementStatus = 'ACTIVE'")
  int blockActiveByPerformance(
      @Param("performanceId") UUID performanceId,
      @Param("reason") String reason,
      @Param("now") Instant now);
}
