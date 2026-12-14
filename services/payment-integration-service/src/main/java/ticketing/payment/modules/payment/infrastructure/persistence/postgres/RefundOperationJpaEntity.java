package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "refund_operations")
public class RefundOperationJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "payment_session_id", nullable = false)
  private UUID paymentSessionId;

  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "provider_code", nullable = false, length = 32)
  private String providerCode;

  @Column(name = "amount_minor_units", nullable = false)
  private long amountMinorUnits;

  @Column(name = "currency", nullable = false, length = 3)
  private String currency;

  @Column(name = "idempotency_key", nullable = false, unique = true, length = 128)
  private String idempotencyKey;

  @Column(name = "provider_refund_reference", length = 256)
  private String providerRefundReference;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "reason", nullable = false, length = 256)
  private String reason;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected RefundOperationJpaEntity() {}

  public RefundOperationJpaEntity(
      UUID id,
      UUID paymentSessionId,
      UUID bookingId,
      String providerCode,
      long amountMinorUnits,
      String currency,
      String idempotencyKey,
      String providerRefundReference,
      String status,
      String reason,
      Instant createdAt,
      Instant updatedAt) {
    this.id = id;
    this.paymentSessionId = paymentSessionId;
    this.bookingId = bookingId;
    this.providerCode = providerCode;
    this.amountMinorUnits = amountMinorUnits;
    this.currency = currency;
    this.idempotencyKey = idempotencyKey;
    this.providerRefundReference = providerRefundReference;
    this.status = status;
    this.reason = reason;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public String getProviderCode() {
    return providerCode;
  }

  public long getAmountMinorUnits() {
    return amountMinorUnits;
  }

  public String getCurrency() {
    return currency;
  }

  public String getIdempotencyKey() {
    return idempotencyKey;
  }

  public String getProviderRefundReference() {
    return providerRefundReference;
  }

  public void setProviderRefundReference(String providerRefundReference) {
    this.providerRefundReference = providerRefundReference;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public String getReason() {
    return reason;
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
