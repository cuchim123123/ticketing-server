package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment_sessions")
public class PaymentSessionJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "booking_id", nullable = false, unique = true)
  private UUID bookingId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "customer_id", nullable = false)
  private UUID customerId;

  @Column(name = "amount_minor_units", nullable = false)
  private long amountMinorUnits;

  @Column(name = "currency", nullable = false, length = 3)
  private String currency;

  @Column(name = "initiation_gate_status", nullable = false, length = 16)
  private String initiationGateStatus;

  @Column(name = "collection_status", nullable = false, length = 24)
  private String collectionStatus;

  @Column(name = "active_provider_code", length = 32)
  private String activeProviderCode;

  @Column(name = "collected_provider_code", length = 32)
  private String collectedProviderCode;

  @Column(name = "checkout_deadline")
  private Instant checkoutDeadline;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected PaymentSessionJpaEntity() {}

  public PaymentSessionJpaEntity(
      UUID id,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      long amountMinorUnits,
      String currency,
      String initiationGateStatus,
      String collectionStatus,
      String activeProviderCode,
      String collectedProviderCode,
      Instant checkoutDeadline,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = id;
    this.bookingId = bookingId;
    this.performanceId = performanceId;
    this.customerId = customerId;
    this.amountMinorUnits = amountMinorUnits;
    this.currency = currency;
    this.initiationGateStatus = initiationGateStatus;
    this.collectionStatus = collectionStatus;
    this.activeProviderCode = activeProviderCode;
    this.collectedProviderCode = collectedProviderCode;
    this.checkoutDeadline = checkoutDeadline;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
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

  public long getAmountMinorUnits() {
    return amountMinorUnits;
  }

  public String getCurrency() {
    return currency;
  }

  public String getInitiationGateStatus() {
    return initiationGateStatus;
  }

  public void setInitiationGateStatus(String initiationGateStatus) {
    this.initiationGateStatus = initiationGateStatus;
  }

  public String getCollectionStatus() {
    return collectionStatus;
  }

  public void setCollectionStatus(String collectionStatus) {
    this.collectionStatus = collectionStatus;
  }

  public String getActiveProviderCode() {
    return activeProviderCode;
  }

  public void setActiveProviderCode(String activeProviderCode) {
    this.activeProviderCode = activeProviderCode;
  }

  public String getCollectedProviderCode() {
    return collectedProviderCode;
  }

  public void setCollectedProviderCode(String collectedProviderCode) {
    this.collectedProviderCode = collectedProviderCode;
  }

  public Instant getCheckoutDeadline() {
    return checkoutDeadline;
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
