package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "booking_entitlements")
public class BookingEntitlementJpaEntity {
  @Id
  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "customer_id", nullable = false)
  private UUID customerId;

  @Column(name = "expected_quantity", nullable = false)
  private int expectedQuantity;

  @Column(name = "entitlement_status", nullable = false, length = 16)
  private String entitlementStatus;

  @Column(name = "availability_status", nullable = false, length = 16)
  private String availabilityStatus;

  @Column(name = "available_verified_at")
  private Instant availableVerifiedAt;

  @Column(name = "blocked_reason", length = 256)
  private String blockedReason;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected BookingEntitlementJpaEntity() {}

  public BookingEntitlementJpaEntity(
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      int expectedQuantity,
      String entitlementStatus,
      String availabilityStatus,
      Instant availableVerifiedAt,
      String blockedReason,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.bookingId = bookingId;
    this.performanceId = performanceId;
    this.customerId = customerId;
    this.expectedQuantity = expectedQuantity;
    this.entitlementStatus = entitlementStatus;
    this.availabilityStatus = availabilityStatus;
    this.availableVerifiedAt = availableVerifiedAt;
    this.blockedReason = blockedReason;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public UUID getCustomerId() {
    return customerId;
  }

  public int getExpectedQuantity() {
    return expectedQuantity;
  }

  public String getEntitlementStatus() {
    return entitlementStatus;
  }

  public void setEntitlementStatus(String entitlementStatus) {
    this.entitlementStatus = entitlementStatus;
  }

  public String getAvailabilityStatus() {
    return availabilityStatus;
  }

  public void setAvailabilityStatus(String availabilityStatus) {
    this.availabilityStatus = availabilityStatus;
  }

  public Instant getAvailableVerifiedAt() {
    return availableVerifiedAt;
  }

  public void setAvailableVerifiedAt(Instant availableVerifiedAt) {
    this.availableVerifiedAt = availableVerifiedAt;
  }

  public String getBlockedReason() {
    return blockedReason;
  }

  public void setBlockedReason(String blockedReason) {
    this.blockedReason = blockedReason;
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
