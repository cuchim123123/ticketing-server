package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.PageRequest;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.modules.booking.domain.valueobjects.FulfillmentStatus;
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;

public final class JpaBookingRepository implements BookingRepository {
  private final SpringDataBookingRepository bookingRepo;
  private final SpringDataBookingLineRepository lineRepo;
  private final SpringDataCancellationIntentRepository intentRepo;

  public JpaBookingRepository(
      SpringDataBookingRepository bookingRepo,
      SpringDataBookingLineRepository lineRepo,
      SpringDataCancellationIntentRepository intentRepo) {
    this.bookingRepo = Objects.requireNonNull(bookingRepo, "bookingRepo required");
    this.lineRepo = Objects.requireNonNull(lineRepo, "lineRepo required");
    this.intentRepo = Objects.requireNonNull(intentRepo, "intentRepo required");
  }

  @Override
  public Optional<Booking> findById(UUID bookingId) {
    return bookingRepo.findById(bookingId).map(this::toDomain);
  }

  @Override
  public Optional<Booking> findByIdForUpdate(UUID bookingId) {
    return bookingRepo.findByIdForUpdate(bookingId).map(this::toDomain);
  }

  @Override
  public Optional<Booking> findByReservationId(UUID reservationId) {
    return bookingRepo.findByReservationId(reservationId).map(this::toDomain);
  }

  @Override
  public List<Booking> findByPerformanceId(UUID performanceId) {
    return bookingRepo.findByPerformanceId(performanceId).stream().map(this::toDomain).toList();
  }

  @Override
  public List<Booking> findByPerformanceIdPage(
      UUID performanceId, UUID afterBookingId, int pageSize) {
    return bookingRepo
        .findByPerformanceIdPage(
            performanceId, afterBookingId, PageRequest.of(0, Math.max(1, pageSize)))
        .stream()
        .map(this::toDomain)
        .toList();
  }

  @Override
  public List<Booking> findExpiredUnpaidBookings(Instant now, int limit) {
    return bookingRepo
        .findExpiredUnpaidBookings(now, PageRequest.of(0, Math.max(1, limit)))
        .stream()
        .map(this::toDomain)
        .toList();
  }

  @Override
  public List<Booking> findUnavailableAtCheckInCloseBookings(Instant now, int limit) {
    return bookingRepo
        .findUnavailableAtCheckInCloseBookings(now, PageRequest.of(0, Math.max(1, limit)))
        .stream()
        .map(this::toDomain)
        .toList();
  }

  @Override
  public Booking save(Booking booking) {
    BookingJpaEntity existing = bookingRepo.findById(booking.id()).orElse(null);
    BookingJpaEntity saved;
    if (existing == null) {
      saved =
          bookingRepo.saveAndFlush(
              new BookingJpaEntity(
                  booking.id(),
                  booking.reservationId(),
                  booking.customerId(),
                  booking.eventId(),
                  booking.performanceId(),
                  booking.campaignId(),
                  booking.offerId(),
                  booking.categoryId(),
                  booking.quantity(),
                  booking.unitPriceMinor(),
                  booking.totalAmountMinor(),
                  booking.currency(),
                  booking.bookingStatus().name(),
                  booking.paymentStatus().name(),
                  booking.fulfillmentStatus().name(),
                  booking.checkoutDeadline(),
                  booking.cancellationEnabled(),
                  booking.cancellationDeadline(),
                  booking.checkInClosesAt(),
                  booking.lastSellableAt(),
                  booking.paymentSessionId(),
                  booking.releaseAuthorizationId(),
                  booking.availableVerifiedAt(),
                  booking.version(),
                  booking.createdAt(),
                  booking.updatedAt()));
      List<BookingLineJpaEntity> lineEntities = new ArrayList<>(booking.lines().size());
      for (BookingLine line : booking.lines()) {
        lineEntities.add(
            new BookingLineJpaEntity(
                UuidBookingIdGenerator.nextUuidV7(),
                saved.getId(),
                line.lineIndex(),
                line.offerId(),
                line.categoryId(),
                line.quantity(),
                line.unitPriceMinor(),
                line.lineTotalMinor(),
                line.currency()));
      }
      lineRepo.saveAllAndFlush(lineEntities);
    } else {
      if (existing.getVersion() != booking.version()) {
        throw new ObjectOptimisticLockingFailureException(BookingJpaEntity.class, booking.id());
      }
      existing.setBookingStatus(booking.bookingStatus().name());
      existing.setPaymentStatus(booking.paymentStatus().name());
      existing.setFulfillmentStatus(booking.fulfillmentStatus().name());
      existing.setCancellationEnabled(booking.cancellationEnabled());
      existing.setCancellationDeadline(booking.cancellationDeadline());
      existing.setCheckInClosesAt(booking.checkInClosesAt());
      existing.setLastSellableAt(booking.lastSellableAt());
      existing.setPaymentSessionId(booking.paymentSessionId());
      existing.setReleaseAuthorizationId(booking.releaseAuthorizationId());
      existing.setAvailableVerifiedAt(booking.availableVerifiedAt());
      existing.setUpdatedAt(booking.updatedAt());
      saved = bookingRepo.saveAndFlush(existing);
    }
    return toDomain(saved);
  }

  @Override
  public Optional<CancellationIntent> findCancellationIntent(UUID bookingId) {
    return intentRepo
        .findByBookingId(bookingId)
        .map(
            e ->
                new CancellationIntent(
                    e.getId(),
                    e.getBookingId(),
                    CancellationIntentType.valueOf(e.getIntentType()),
                    e.getRequestedAt(),
                    e.getReason(),
                    e.isHonored()));
  }

  @Override
  public CancellationIntent saveCancellationIntent(CancellationIntent intent) {
    CancellationIntentJpaEntity existing =
        intentRepo.findByBookingId(intent.bookingId()).orElse(null);
    CancellationIntentJpaEntity saved;
    if (existing == null) {
      saved =
          intentRepo.saveAndFlush(
              new CancellationIntentJpaEntity(
                  intent.id(),
                  intent.bookingId(),
                  intent.intentType().name(),
                  intent.requestedAt(),
                  intent.reason(),
                  intent.honored()));
    } else {
      existing.setHonored(intent.honored());
      saved = intentRepo.saveAndFlush(existing);
    }
    return new CancellationIntent(
        saved.getId(),
        saved.getBookingId(),
        CancellationIntentType.valueOf(saved.getIntentType()),
        saved.getRequestedAt(),
        saved.getReason(),
        saved.isHonored());
  }

  @Override
  public void deleteCancellationIntent(UUID bookingId) {
    intentRepo.deleteByBookingId(bookingId);
  }

  @Override
  public int updateActivePerformanceDeadlines(
      UUID performanceId,
      Instant lastSellableAt,
      Instant checkInClosesAt,
      Boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant now) {
    return bookingRepo.updateActivePerformanceDeadlines(
        performanceId,
        lastSellableAt,
        checkInClosesAt,
        cancellationEnabled,
        cancellationDeadline,
        now);
  }

  private Booking toDomain(BookingJpaEntity e) {
    List<BookingLine> lines =
        lineRepo.findByBookingIdOrderByLineIndexAsc(e.getId()).stream()
            .map(
                l ->
                    new BookingLine(
                        l.getLineIndex(),
                        l.getOfferId(),
                        l.getCategoryId(),
                        l.getQuantity(),
                        l.getUnitPriceMinor(),
                        l.getCurrency()))
            .toList();
    return Booking.reconstitute(
        e.getId(),
        e.getReservationId(),
        e.getCustomerId(),
        e.getEventId(),
        e.getPerformanceId(),
        e.getCampaignId(),
        e.getOfferId(),
        e.getCategoryId(),
        e.getQuantity(),
        e.getUnitPriceMinor(),
        e.getTotalAmountMinor(),
        e.getCurrency(),
        lines,
        BookingStatus.valueOf(e.getBookingStatus()),
        PaymentStatus.valueOf(e.getPaymentStatus()),
        FulfillmentStatus.valueOf(e.getFulfillmentStatus()),
        e.getCheckoutDeadline(),
        e.isCancellationEnabled(),
        e.getCancellationDeadline(),
        e.getCheckInClosesAt(),
        e.getLastSellableAt(),
        e.getPaymentSessionId(),
        e.getReleaseAuthorizationId(),
        e.getAvailableVerifiedAt(),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }
}
