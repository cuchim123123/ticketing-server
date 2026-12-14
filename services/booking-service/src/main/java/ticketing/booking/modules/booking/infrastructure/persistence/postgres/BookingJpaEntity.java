package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "bookings")
public class BookingJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "reservation_id", nullable = false, unique = true)
  private UUID reservationId;

  @Column(name = "customer_id", nullable = false)
  private UUID customerId;

  @Column(name = "event_id", nullable = false)
  private UUID eventId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Column(name = "offer_id", nullable = false)
  private UUID offerId;

  @Column(name = "category_id", nullable = false)
  private UUID categoryId;

  @Column(name = "quantity", nullable = false)
  private int quantity;

  @Column(name = "unit_price_minor", nullable = false)
  private long unitPriceMinor;

  @Column(name = "total_amount_minor", nullable = false)
  private long totalAmountMinor;

  @Column(name = "currency", nullable = false, length = 3)
  private String currency;

  @Column(name = "booking_status", nullable = false, length = 32)
  private String bookingStatus;

  @Column(name = "payment_status", nullable = false, length = 32)
  private String paymentStatus;

  @Column(name = "fulfillment_status", nullable = false, length = 32)
  private String fulfillmentStatus;

  @Column(name = "checkout_deadline", nullable = false)
  private Instant checkoutDeadline;

  @Column(name = "cancellation_enabled", nullable = false)
  private boolean cancellationEnabled;

  @Column(name = "cancellation_deadline")
  private Instant cancellationDeadline;

  @Column(name = "check_in_closes_at", nullable = false)
  private Instant checkInClosesAt;

  @Column(name = "last_sellable_at")
  private Instant lastSellableAt;

  @Column(name = "payment_session_id")
  private UUID paymentSessionId;

  @Column(name = "release_authorization_id")
  private UUID releaseAuthorizationId;

  @Column(name = "available_verified_at")
  private Instant availableVerifiedAt;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected BookingJpaEntity() {}

  public BookingJpaEntity(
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
      String bookingStatus,
      String paymentStatus,
      String fulfillmentStatus,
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
    this.id = id;
    this.reservationId = reservationId;
    this.customerId = customerId;
    this.eventId = eventId;
    this.performanceId = performanceId;
    this.campaignId = campaignId;
    this.offerId = offerId;
    this.categoryId = categoryId;
    this.quantity = quantity;
    this.unitPriceMinor = unitPriceMinor;
    this.totalAmountMinor = totalAmountMinor;
    this.currency = currency;
    this.bookingStatus = bookingStatus;
    this.paymentStatus = paymentStatus;
    this.fulfillmentStatus = fulfillmentStatus;
    this.checkoutDeadline = checkoutDeadline;
    this.cancellationEnabled = cancellationEnabled;
    this.cancellationDeadline = cancellationDeadline;
    this.checkInClosesAt = checkInClosesAt;
    this.lastSellableAt = lastSellableAt;
    this.paymentSessionId = paymentSessionId;
    this.releaseAuthorizationId = releaseAuthorizationId;
    this.availableVerifiedAt = availableVerifiedAt;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getReservationId() {
    return reservationId;
  }

  public UUID getCustomerId() {
    return customerId;
  }

  public UUID getEventId() {
    return eventId;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public UUID getCampaignId() {
    return campaignId;
  }

  public UUID getOfferId() {
    return offerId;
  }

  public UUID getCategoryId() {
    return categoryId;
  }

  public int getQuantity() {
    return quantity;
  }

  public long getUnitPriceMinor() {
    return unitPriceMinor;
  }

  public long getTotalAmountMinor() {
    return totalAmountMinor;
  }

  public String getCurrency() {
    return currency;
  }

  public String getBookingStatus() {
    return bookingStatus;
  }

  public void setBookingStatus(String bookingStatus) {
    this.bookingStatus = bookingStatus;
  }

  public String getPaymentStatus() {
    return paymentStatus;
  }

  public void setPaymentStatus(String paymentStatus) {
    this.paymentStatus = paymentStatus;
  }

  public String getFulfillmentStatus() {
    return fulfillmentStatus;
  }

  public void setFulfillmentStatus(String fulfillmentStatus) {
    this.fulfillmentStatus = fulfillmentStatus;
  }

  public Instant getCheckoutDeadline() {
    return checkoutDeadline;
  }

  public boolean isCancellationEnabled() {
    return cancellationEnabled;
  }

  public void setCancellationEnabled(boolean cancellationEnabled) {
    this.cancellationEnabled = cancellationEnabled;
  }

  public Instant getCancellationDeadline() {
    return cancellationDeadline;
  }

  public void setCancellationDeadline(Instant cancellationDeadline) {
    this.cancellationDeadline = cancellationDeadline;
  }

  public Instant getCheckInClosesAt() {
    return checkInClosesAt;
  }

  public void setCheckInClosesAt(Instant checkInClosesAt) {
    this.checkInClosesAt = checkInClosesAt;
  }

  public Instant getLastSellableAt() {
    return lastSellableAt;
  }

  public void setLastSellableAt(Instant lastSellableAt) {
    this.lastSellableAt = lastSellableAt;
  }

  public UUID getPaymentSessionId() {
    return paymentSessionId;
  }

  public void setPaymentSessionId(UUID paymentSessionId) {
    this.paymentSessionId = paymentSessionId;
  }

  public UUID getReleaseAuthorizationId() {
    return releaseAuthorizationId;
  }

  public void setReleaseAuthorizationId(UUID releaseAuthorizationId) {
    this.releaseAuthorizationId = releaseAuthorizationId;
  }

  public Instant getAvailableVerifiedAt() {
    return availableVerifiedAt;
  }

  public void setAvailableVerifiedAt(Instant availableVerifiedAt) {
    this.availableVerifiedAt = availableVerifiedAt;
  }

  public long getVersion() {
    return version;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }
}
