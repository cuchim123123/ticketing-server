package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingDetailView;
import ticketing.booking.modules.booking.application.models.BookingSummary;
import ticketing.booking.modules.booking.application.models.BookingTimelineView;
import ticketing.booking.modules.booking.application.ports.outbound.BookingReadPort;

public final class JpaBookingReadDao implements BookingReadPort {
  private final SpringDataBookingRepository bookingRepo;
  private final SpringDataCancellationIntentRepository intentRepo;
  private final SpringDataBookingTimelineRepository timelineRepo;

  public JpaBookingReadDao(
      SpringDataBookingRepository bookingRepo,
      SpringDataCancellationIntentRepository intentRepo,
      SpringDataBookingTimelineRepository timelineRepo) {
    this.bookingRepo = Objects.requireNonNull(bookingRepo, "bookingRepo required");
    this.intentRepo = Objects.requireNonNull(intentRepo, "intentRepo required");
    this.timelineRepo = Objects.requireNonNull(timelineRepo, "timelineRepo required");
  }

  @Override
  public Optional<BookingDetailView> findDetailById(UUID bookingId) {
    return bookingRepo
        .findById(bookingId)
        .map(
            e -> {
              CancellationIntentJpaEntity intent =
                  intentRepo.findByBookingId(bookingId).orElse(null);
              List<BookingTimelineView> timeline =
                  timelineRepo.findByBookingIdOrderByOccurredAtAsc(bookingId).stream()
                      .map(
                          t ->
                              new BookingTimelineView(
                                  t.getId(), t.getEventType(), t.getDetail(), t.getOccurredAt()))
                      .toList();
              return new BookingDetailView(
                  toSummary(e),
                  intent == null ? null : intent.getIntentType(),
                  intent == null ? null : intent.getRequestedAt(),
                  timeline);
            });
  }

  @Override
  public List<BookingSummary> listByCustomer(UUID customerId) {
    return bookingRepo.findByCustomerIdOrderByCreatedAtDesc(customerId).stream()
        .map(this::toSummary)
        .toList();
  }

  @Override
  public Optional<BookingCommercialSummaryView> findCommercialSummaryById(UUID bookingId) {
    return bookingRepo.findById(bookingId).map(this::toCommercialSummary);
  }

  @Override
  public List<BookingCommercialSummaryView> listAllCommercialSummaries() {
    return bookingRepo.findAll().stream().map(this::toCommercialSummary).toList();
  }

  private BookingCommercialSummaryView toCommercialSummary(BookingJpaEntity e) {
    return new BookingCommercialSummaryView(
        e.getId(),
        e.getReservationId(),
        e.getCustomerId(),
        e.getCampaignId(),
        e.getPerformanceId(),
        e.getBookingStatus(),
        e.getFulfillmentStatus(),
        e.getTotalAmountMinor(),
        e.getCurrency(),
        e.getCheckoutDeadline(),
        e.getVersion());
  }

  private BookingSummary toSummary(BookingJpaEntity e) {
    return new BookingSummary(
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
        e.getBookingStatus(),
        e.getPaymentStatus(),
        e.getFulfillmentStatus(),
        e.getCheckoutDeadline(),
        e.isCancellationEnabled(),
        e.getCancellationDeadline(),
        e.getCheckInClosesAt(),
        e.getPaymentSessionId(),
        e.getReleaseAuthorizationId(),
        e.getAvailableVerifiedAt(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }
}
