package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.modules.booking.domain.valueobjects.FulfillmentStatus;
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;

public final class JpaBookingRepository implements BookingRepository {
  private final SpringDataBookingRepository bookingRepo;
  private final SpringDataCancellationIntentRepository intentRepo;

  public JpaBookingRepository(
      SpringDataBookingRepository bookingRepo, SpringDataCancellationIntentRepository intentRepo) {
    this.bookingRepo = Objects.requireNonNull(bookingRepo, "bookingRepo required");
    this.intentRepo = Objects.requireNonNull(intentRepo, "intentRepo required");
  }

  @Override
  public Optional<Booking> findById(UUID bookingId) {
    return bookingRepo.findById(bookingId).map(this::toDomain);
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
                  booking.paymentSessionId(),
                  booking.releaseAuthorizationId(),
                  booking.availableVerifiedAt(),
                  booking.version(),
                  booking.createdAt(),
                  booking.updatedAt()));
    } else {
      existing.setBookingStatus(booking.bookingStatus().name());
      existing.setPaymentStatus(booking.paymentStatus().name());
      existing.setFulfillmentStatus(booking.fulfillmentStatus().name());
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
            row ->
                new CancellationIntent(
                    row.getId(),
                    row.getBookingId(),
                    CancellationIntentType.valueOf(row.getIntentType()),
                    row.getRequestedAt(),
                    row.getReason(),
                    row.isHonored()));
  }

  @Override
  public CancellationIntent saveCancellationIntent(CancellationIntent intent) {
    CancellationIntentJpaEntity existing = intentRepo.findById(intent.id()).orElse(null);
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

  private Booking toDomain(BookingJpaEntity e) {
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
        BookingStatus.valueOf(e.getBookingStatus()),
        PaymentStatus.valueOf(e.getPaymentStatus()),
        FulfillmentStatus.valueOf(e.getFulfillmentStatus()),
        e.getCheckoutDeadline(),
        e.isCancellationEnabled(),
        e.getCancellationDeadline(),
        e.getCheckInClosesAt(),
        e.getPaymentSessionId(),
        e.getReleaseAuthorizationId(),
        e.getAvailableVerifiedAt(),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }
}
