package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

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

public interface SpringDataBookingRepository extends JpaRepository<BookingJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT b FROM BookingJpaEntity b WHERE b.id = :id")
  Optional<BookingJpaEntity> findByIdForUpdate(@Param("id") UUID id);

  Optional<BookingJpaEntity> findByReservationId(UUID reservationId);

  List<BookingJpaEntity> findByPerformanceId(UUID performanceId);

  @Query(
      "SELECT b FROM BookingJpaEntity b"
          + " WHERE b.performanceId = :performanceId"
          + " AND (:afterId IS NULL OR b.id > :afterId)"
          + " ORDER BY b.id ASC")
  List<BookingJpaEntity> findByPerformanceIdPage(
      @Param("performanceId") UUID performanceId,
      @Param("afterId") UUID afterId,
      Pageable pageable);

  @Query(
      "SELECT b FROM BookingJpaEntity b"
          + " WHERE b.bookingStatus IN ('PREPARING', 'CHECKOUT_OPEN')"
          + " AND b.checkoutDeadline <= :now"
          + " ORDER BY b.checkoutDeadline ASC")
  List<BookingJpaEntity> findExpiredUnpaidBookings(@Param("now") Instant now, Pageable pageable);

  @Query(
      "SELECT b FROM BookingJpaEntity b"
          + " WHERE b.bookingStatus = 'CONFIRMED'"
          + " AND b.paymentStatus = 'COLLECTED'"
          + " AND b.availableVerifiedAt IS NULL"
          + " AND b.fulfillmentStatus IN ('NOT_STARTED', 'ISSUANCE_REQUESTED', 'ISSUED')"
          + " AND b.checkInClosesAt <= :now"
          + " ORDER BY b.checkInClosesAt ASC")
  List<BookingJpaEntity> findUnavailableAtCheckInCloseBookings(
      @Param("now") Instant now, Pageable pageable);

  List<BookingJpaEntity> findByCustomerIdOrderByCreatedAtDesc(UUID customerId);

  @Modifying
  @Query(
      "UPDATE BookingJpaEntity b SET"
          + " b.lastSellableAt = COALESCE(:lastSellableAt, b.lastSellableAt),"
          + " b.checkInClosesAt = COALESCE(:checkInClosesAt, b.checkInClosesAt),"
          + " b.cancellationEnabled = COALESCE(:cancellationEnabled, b.cancellationEnabled),"
          + " b.cancellationDeadline = :cancellationDeadline,"
          + " b.updatedAt = :now"
          + " WHERE b.performanceId = :performanceId"
          + " AND b.bookingStatus IN ('PREPARING', 'CHECKOUT_OPEN', 'CONFIRMED', 'CANCELLATION_PENDING')")
  int updateActivePerformanceDeadlines(
      @Param("performanceId") UUID performanceId,
      @Param("lastSellableAt") Instant lastSellableAt,
      @Param("checkInClosesAt") Instant checkInClosesAt,
      @Param("cancellationEnabled") Boolean cancellationEnabled,
      @Param("cancellationDeadline") Instant cancellationDeadline,
      @Param("now") Instant now);
}
