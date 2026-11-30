package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment_quarantine")
public class PaymentQuarantineJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "payment_session_id", nullable = false)
  private UUID paymentSessionId;

  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "provider_code", nullable = false, length = 32)
  private String providerCode;

  @Column(name = "reason", nullable = false, length = 160)
  private String reason;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "resolved_at")
  private Instant resolvedAt;

  protected PaymentQuarantineJpaEntity() {}

  public PaymentQuarantineJpaEntity(
      UUID id,
      UUID paymentSessionId,
      UUID bookingId,
      String providerCode,
      String reason,
      String status,
      Instant createdAt,
      Instant resolvedAt) {
    this.id = id;
    this.paymentSessionId = paymentSessionId;
    this.bookingId = bookingId;
    this.providerCode = providerCode;
    this.reason = reason;
    this.status = status;
    this.createdAt = createdAt;
    this.resolvedAt = resolvedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getPaymentSessionId() {
    return paymentSessionId;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public String getProviderCode() {
    return providerCode;
  }

  public String getReason() {
    return reason;
  }

  public String getStatus() {
    return status;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public Instant getResolvedAt() {
    return resolvedAt;
  }
}
