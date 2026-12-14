package ticketing.booking.modules.booking.domain.aggregates;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.exceptions.BookingDomainException;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.modules.booking.domain.valueobjects.FulfillmentStatus;
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;

/**
 * Authoritative Booking aggregate enforcing frozen commercial terms, explicit separation of
 * booking/payment/fulfillment statuses, safe-release authorization requirement (CV-07/23),
 * late-collection withdrawal preservation (CV-25), and no-show non-refundability (CV-21/22).
 */
public final class Booking {
  private final UUID id;
  private final UUID reservationId;
  private final UUID customerId;
  private final UUID eventId;
  private final UUID performanceId;
  private final UUID campaignId;
  private final UUID offerId;
  private final UUID categoryId;
  private final int quantity;
  private final long unitPriceMinor;
  private final long totalAmountMinor;
  private final String currency;
  private final List<BookingLine> lines;
  private BookingStatus bookingStatus;
  private PaymentStatus paymentStatus;
  private FulfillmentStatus fulfillmentStatus;
  private final Instant checkoutDeadline;
  private boolean cancellationEnabled;
  private Instant cancellationDeadline;
  private Instant checkInClosesAt;
  private Instant lastSellableAt;
  private UUID paymentSessionId;
  private UUID releaseAuthorizationId;
  private Instant availableVerifiedAt;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private Booking(
      UUID id,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      long totalAmountMinor,
      String currency,
      List<BookingLine> lines,
      BookingStatus bookingStatus,
      PaymentStatus paymentStatus,
      FulfillmentStatus fulfillmentStatus,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant lastSellableAt,
      UUID paymentSessionId,
      UUID releaseAuthorizationId,
      Instant availableVerifiedAt,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    if (quantity <= 0) {
      throw new BookingDomainException("INVALID_QUANTITY", "quantity must be > 0");
    }
    if (unitPriceMinor < 0 || totalAmountMinor < 0) {
      throw new BookingDomainException("INVALID_AMOUNT", "price amounts must be >= 0");
    }
    this.id = Objects.requireNonNull(id, "id required");
    this.reservationId = Objects.requireNonNull(reservationId, "reservationId required");
    this.customerId = Objects.requireNonNull(customerId, "customerId required");
    this.eventId = Objects.requireNonNull(eventId, "eventId required");
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.campaignId = Objects.requireNonNull(campaignId, "campaignId required");
    this.offerId = Objects.requireNonNull(offerId, "offerId required");
    this.categoryId = Objects.requireNonNull(categoryId, "categoryId required");
    this.quantity = quantity;
    this.unitPriceMinor = unitPriceMinor;
    this.totalAmountMinor = totalAmountMinor;
    this.currency = Objects.requireNonNull(currency, "currency required");
    this.lines =
        (lines == null || lines.isEmpty())
            ? List.of(new BookingLine(0, offerId, categoryId, quantity, unitPriceMinor, currency))
            : List.copyOf(lines);
    this.bookingStatus = Objects.requireNonNull(bookingStatus, "bookingStatus required");
    this.paymentStatus = Objects.requireNonNull(paymentStatus, "paymentStatus required");
    this.fulfillmentStatus =
        Objects.requireNonNull(fulfillmentStatus, "fulfillmentStatus required");
    this.checkoutDeadline = Objects.requireNonNull(checkoutDeadline, "checkoutDeadline required");
    this.cancellationEnabled = cancellationEnabled;
    this.cancellationDeadline = cancellationDeadline;
    this.checkInClosesAt = Objects.requireNonNull(checkInClosesAt, "checkInClosesAt required");
    this.lastSellableAt = lastSellableAt;
    this.paymentSessionId = paymentSessionId;
    this.releaseAuthorizationId = releaseAuthorizationId;
    this.availableVerifiedAt = availableVerifiedAt;
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public static Booking materialize(
      UUID id,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      String currency,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant now) {
    BookingLine single =
        new BookingLine(0, offerId, categoryId, quantity, unitPriceMinor, currency);
    return materializeWithLines(
        id,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        List.of(single),
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        now);
  }

  public static Booking materializeWithLines(
      UUID id,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      List<BookingLine> lines,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant now) {
    return materializeWithLines(
        id,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        lines,
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        null,
        now);
  }

  public static Booking materializeWithLines(
      UUID id,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      List<BookingLine> lines,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant lastSellableAt,
      Instant now) {
    if (lines == null || lines.isEmpty()) {
      throw new BookingDomainException("EMPTY_BOOKING_LINES", "At least one booking line required");
    }
    BookingLine primary = lines.getFirst();
    String expectedCurrency = primary.currency();
    int totalQty = 0;
    long totalMinor = 0L;
    for (BookingLine line : lines) {
      if (!expectedCurrency.equals(line.currency())) {
        throw new BookingDomainException(
            "MIXED_CURRENCY", "All booking lines must share currency " + expectedCurrency);
      }
      totalQty = Math.addExact(totalQty, line.quantity());
      totalMinor = Math.addExact(totalMinor, line.lineTotalMinor());
    }
    return new Booking(
        id,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        primary.offerId(),
        primary.categoryId(),
        totalQty,
        primary.unitPriceMinor(),
        totalMinor,
        expectedCurrency,
        lines,
        BookingStatus.PREPARING,
        PaymentStatus.PENDING,
        FulfillmentStatus.NOT_STARTED,
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        lastSellableAt,
        null,
        null,
        null,
        0L,
        now,
        now);
  }

  public static Booking reconstitute(
      UUID id,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      long totalAmountMinor,
      String currency,
      List<BookingLine> lines,
      BookingStatus bookingStatus,
      PaymentStatus paymentStatus,
      FulfillmentStatus fulfillmentStatus,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      UUID paymentSessionId,
      UUID releaseAuthorizationId,
      Instant availableVerifiedAt,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return reconstitute(
        id,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        offerId,
        categoryId,
        quantity,
        unitPriceMinor,
        totalAmountMinor,
        currency,
        lines,
        bookingStatus,
        paymentStatus,
        fulfillmentStatus,
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        null,
        paymentSessionId,
        releaseAuthorizationId,
        availableVerifiedAt,
        version,
        createdAt,
        updatedAt);
  }

  public static Booking reconstitute(
      UUID id,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      long totalAmountMinor,
      String currency,
      List<BookingLine> lines,
      BookingStatus bookingStatus,
      PaymentStatus paymentStatus,
      FulfillmentStatus fulfillmentStatus,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant lastSellableAt,
      UUID paymentSessionId,
      UUID releaseAuthorizationId,
      Instant availableVerifiedAt,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new Booking(
        id,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        offerId,
        categoryId,
        quantity,
        unitPriceMinor,
        totalAmountMinor,
        currency,
        lines,
        bookingStatus,
        paymentStatus,
        fulfillmentStatus,
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        lastSellableAt,
        paymentSessionId,
        releaseAuthorizationId,
        availableVerifiedAt,
        version,
        createdAt,
        updatedAt);
  }

  public void openCheckout(UUID sessionId, Instant now) {
    Objects.requireNonNull(now, "now required");
    if (bookingStatus == BookingStatus.CHECKOUT_OPEN
        && Objects.equals(paymentSessionId, sessionId)) {
      return;
    }
    if (bookingStatus != BookingStatus.PREPARING && bookingStatus != BookingStatus.CHECKOUT_OPEN) {
      throw new BookingDomainException(
          "CHECKOUT_NOT_ALLOWED", "Cannot open checkout from status " + bookingStatus);
    }
    if (!now.isBefore(checkoutDeadline)) {
      throw new BookingDomainException(
          "CHECKOUT_DEADLINE_EXPIRED", "Checkout deadline expired at " + checkoutDeadline);
    }
    if (sessionId != null) {
      this.paymentSessionId = sessionId;
    }
    this.paymentStatus = PaymentStatus.SESSION_READY;
    this.bookingStatus = BookingStatus.CHECKOUT_OPEN;
    this.updatedAt = now;
  }

  /**
   * Applies authoritative verified payment collection (NEVER triggered by browser redirect!).
   * Returns true if an eligible pre-existing UNPAID_WITHDRAWAL intent must now be honored as a paid
   * cancellation (CV-25); false if booking proceeds to normal CONFIRMED + ticket issuance.
   */
  public boolean applyVerifiedCollection(CancellationIntent existingIntent, Instant now) {
    Objects.requireNonNull(now, "now required");
    if (paymentStatus == PaymentStatus.COLLECTED
        || bookingStatus == BookingStatus.CONFIRMED
        || bookingStatus == BookingStatus.REFUNDED) {
      return false;
    }
    if (bookingStatus == BookingStatus.UNPAID_CLOSED) {
      throw new BookingDomainException(
          "INVARIANT_BREACH",
          "Verified payment collection arrived after UNPAID_CLOSED — requires quarantine");
    }
    this.paymentStatus = PaymentStatus.COLLECTED;
    this.updatedAt = now;

    if (existingIntent != null
        && (existingIntent.intentType() == CancellationIntentType.ORGANIZER_CANCELLATION
            || (existingIntent.intentType() == CancellationIntentType.UNPAID_WITHDRAWAL
                && isCancellationEligibleAt(existingIntent.requestedAt())))) {
      this.bookingStatus = BookingStatus.CANCELLATION_PENDING;
      return true;
    }
    this.bookingStatus = BookingStatus.CONFIRMED;
    this.fulfillmentStatus = FulfillmentStatus.ISSUANCE_REQUESTED;
    return false;
  }

  public void applyReleaseAuthorization(UUID authorizationId, Instant now) {
    Objects.requireNonNull(now, "now required");
    if (authorizationId == null) {
      throw new BookingDomainException(
          "RELEASE_AUTHORIZATION_REQUIRED",
          "Cannot close unpaid booking without durable ReleaseAuthorization (CV-07/23)");
    }
    if (bookingStatus == BookingStatus.UNPAID_CLOSED) {
      return;
    }
    if (paymentStatus == PaymentStatus.COLLECTED || bookingStatus == BookingStatus.CONFIRMED) {
      throw new BookingDomainException(
          "CANNOT_RELEASE_PAID_BOOKING", "Paid/confirmed booking cannot be closed as unpaid");
    }
    this.releaseAuthorizationId = authorizationId;
    this.paymentStatus = PaymentStatus.RELEASE_AUTHORIZED;
    this.bookingStatus = BookingStatus.UNPAID_CLOSED;
    this.updatedAt = now;
  }

  public void quarantine(Instant now) {
    Objects.requireNonNull(now, "now required");
    this.bookingStatus = BookingStatus.QUARANTINED;
    this.paymentStatus = PaymentStatus.QUARANTINED;
    this.updatedAt = now;
  }

  public void requestPaidCancellation(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (bookingStatus == BookingStatus.CANCELLATION_PENDING
        || bookingStatus == BookingStatus.REFUND_PENDING
        || bookingStatus == BookingStatus.REFUNDED) {
      return;
    }
    if (bookingStatus != BookingStatus.CONFIRMED) {
      throw new BookingDomainException(
          "CANCELLATION_NOT_ALLOWED",
          "Paid cancellation requires CONFIRMED status; was " + bookingStatus);
    }
    if (!isCancellationEligibleAt(now)) {
      throw new BookingDomainException(
          "CANCELLATION_WINDOW_CLOSED",
          "Ordinary cancellation is disabled or past deadline " + cancellationDeadline);
    }
    this.bookingStatus = BookingStatus.CANCELLATION_PENDING;
    this.updatedAt = now;
  }

  public void initiateOrganizerCancellation(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (bookingStatus == BookingStatus.UNPAID_CLOSED
        || bookingStatus == BookingStatus.REFUNDED
        || bookingStatus == BookingStatus.CANCELLED) {
      return;
    }
    if (paymentStatus == PaymentStatus.COLLECTED || bookingStatus == BookingStatus.CONFIRMED) {
      this.bookingStatus = BookingStatus.CANCELLATION_PENDING;
    }
    this.updatedAt = now;
  }

  public void markTicketsAvailable(Instant verifiedAt, Instant now) {
    Objects.requireNonNull(verifiedAt, "verifiedAt required");
    Objects.requireNonNull(now, "now required");
    if (fulfillmentStatus == FulfillmentStatus.BLOCKED) {
      return;
    }
    if (!verifiedAt.isBefore(checkInClosesAt)) {
      throw new BookingDomainException(
          "LATE_AVAILABILITY_AFTER_CHECKIN_CLOSE",
          "Ticket availability verified at/after check-in close K cannot count as usable fulfillment");
    }
    this.fulfillmentStatus = FulfillmentStatus.AVAILABLE;
    this.availableVerifiedAt = verifiedAt;
    this.updatedAt = now;
  }

  public void markEntitlementBlocked(Instant now) {
    Objects.requireNonNull(now, "now required");
    this.fulfillmentStatus = FulfillmentStatus.BLOCKED;
    if (paymentStatus == PaymentStatus.COLLECTED) {
      this.bookingStatus = BookingStatus.REFUND_PENDING;
      this.paymentStatus = PaymentStatus.REFUND_REQUESTED;
    }
    this.updatedAt = now;
  }

  /**
   * AUD-15 / CV-10: Transitions an unfulfilled CONFIRMED booking at check-in close K into
   * CANCELLATION_PENDING so Ticketing irreversibly blocks entitlement BEFORE any refund or
   * inventory retirement is emitted.
   */
  public void beginExceptionalCloseCancellation(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (fulfillmentStatus == FulfillmentStatus.AVAILABLE && availableVerifiedAt != null) {
      throw new BookingDomainException(
          "NO_SHOW_NON_REFUNDABLE",
          "Usable tickets were verified AVAILABLE before check-in close; no-show refund denied (CV-22)");
    }
    if (paymentStatus != PaymentStatus.COLLECTED) {
      throw new BookingDomainException(
          "PAYMENT_NOT_COLLECTED", "Exceptional refund requires collected payment");
    }
    if (bookingStatus == BookingStatus.CANCELLATION_PENDING
        || bookingStatus == BookingStatus.REFUND_PENDING
        || bookingStatus == BookingStatus.REFUNDED) {
      return;
    }
    this.bookingStatus = BookingStatus.CANCELLATION_PENDING;
    this.updatedAt = now;
  }

  /**
   * AUD-16: Compensates an ordinary paid cancellation rejected by Ticketing (e.g., deadline passed
   * or ticket already redeemed), returning CANCELLATION_PENDING cleanly back to CONFIRMED.
   */
  public boolean revertRejectedPaidCancellation(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (bookingStatus != BookingStatus.CANCELLATION_PENDING) {
      return false;
    }
    this.bookingStatus = BookingStatus.CONFIRMED;
    this.updatedAt = now;
    return true;
  }

  public void updatePerformanceDeadlines(
      Instant newLastSellableAt,
      Instant newCheckInClosesAt,
      Boolean newCancellationEnabled,
      Instant newCancellationDeadline,
      Instant now) {
    Objects.requireNonNull(now, "now required");
    if (newLastSellableAt != null) {
      this.lastSellableAt = newLastSellableAt;
    }
    if (newCheckInClosesAt != null) {
      this.checkInClosesAt = newCheckInClosesAt;
    }
    if (newCancellationEnabled != null) {
      this.cancellationEnabled = newCancellationEnabled;
      this.cancellationDeadline = newCancellationEnabled ? newCancellationDeadline : null;
    } else if (newCancellationDeadline != null) {
      this.cancellationDeadline = newCancellationDeadline;
    }
    this.updatedAt = now;
  }

  /**
   * CV-21 / CV-22: Exceptional refund at check-in close K is ONLY permitted when no usable
   * accessible ticket entitlement existed before K. If tickets were ALREADY verified AVAILABLE
   * before K, an unused no-show is strictly non-refundable!
   */
  public void requestExceptionalUnavailableRefund(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (fulfillmentStatus == FulfillmentStatus.AVAILABLE && availableVerifiedAt != null) {
      throw new BookingDomainException(
          "NO_SHOW_NON_REFUNDABLE",
          "Usable tickets were verified AVAILABLE before check-in close; no-show refund denied (CV-22)");
    }
    if (paymentStatus != PaymentStatus.COLLECTED) {
      throw new BookingDomainException(
          "PAYMENT_NOT_COLLECTED", "Exceptional refund requires collected payment");
    }
    this.fulfillmentStatus = FulfillmentStatus.BLOCKED;
    this.bookingStatus = BookingStatus.REFUND_PENDING;
    this.paymentStatus = PaymentStatus.REFUND_REQUESTED;
    this.updatedAt = now;
  }

  public void markRefundSettled(Instant now) {
    Objects.requireNonNull(now, "now required");
    if (bookingStatus == BookingStatus.REFUNDED) {
      return;
    }
    this.paymentStatus = PaymentStatus.REFUNDED;
    this.bookingStatus = BookingStatus.REFUNDED;
    this.updatedAt = now;
  }

  public boolean isCancellationEligibleAt(Instant moment) {
    return cancellationEnabled
        && cancellationDeadline != null
        && moment != null
        && moment.isBefore(cancellationDeadline);
  }

  public UUID id() {
    return id;
  }

  public UUID reservationId() {
    return reservationId;
  }

  public UUID customerId() {
    return customerId;
  }

  public UUID eventId() {
    return eventId;
  }

  public UUID performanceId() {
    return performanceId;
  }

  public UUID campaignId() {
    return campaignId;
  }

  public UUID offerId() {
    return offerId;
  }

  public UUID categoryId() {
    return categoryId;
  }

  public int quantity() {
    return quantity;
  }

  public long unitPriceMinor() {
    return unitPriceMinor;
  }

  public long totalAmountMinor() {
    return totalAmountMinor;
  }

  public String currency() {
    return currency;
  }

  public List<BookingLine> lines() {
    return lines;
  }

  public BookingStatus bookingStatus() {
    return bookingStatus;
  }

  public PaymentStatus paymentStatus() {
    return paymentStatus;
  }

  public FulfillmentStatus fulfillmentStatus() {
    return fulfillmentStatus;
  }

  public Instant checkoutDeadline() {
    return checkoutDeadline;
  }

  public boolean cancellationEnabled() {
    return cancellationEnabled;
  }

  public Instant cancellationDeadline() {
    return cancellationDeadline;
  }

  public Instant checkInClosesAt() {
    return checkInClosesAt;
  }

  public Instant lastSellableAt() {
    return lastSellableAt;
  }

  public UUID paymentSessionId() {
    return paymentSessionId;
  }

  public UUID releaseAuthorizationId() {
    return releaseAuthorizationId;
  }

  public Instant availableVerifiedAt() {
    return availableVerifiedAt;
  }

  public long version() {
    return version;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
