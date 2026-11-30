package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment_attempts")
public class PaymentAttemptJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "payment_session_id", nullable = false)
  private UUID paymentSessionId;

  @Column(name = "provider_code", nullable = false, length = 32)
  private String providerCode;

  @Column(name = "attempt_number", nullable = false)
  private int attemptNumber;

  @Column(name = "idempotency_key", nullable = false, unique = true, length = 128)
  private String idempotencyKey;

  @Column(name = "provider_reference", length = 256)
  private String providerReference;

  @Column(name = "status", nullable = false, length = 32)
  private String status;

  @Column(name = "definitively_non_collectible", nullable = false)
  private boolean definitivelyNonCollectible;

  @Column(name = "failure_reason", length = 256)
  private String failureReason;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected PaymentAttemptJpaEntity() {}

  public PaymentAttemptJpaEntity(
      UUID id,
      UUID paymentSessionId,
      String providerCode,
      int attemptNumber,
      String idempotencyKey,
      String providerReference,
      String status,
      boolean definitivelyNonCollectible,
      String failureReason,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = id;
    this.paymentSessionId = paymentSessionId;
    this.providerCode = providerCode;
    this.attemptNumber = attemptNumber;
    this.idempotencyKey = idempotencyKey;
    this.providerReference = providerReference;
    this.status = status;
    this.definitivelyNonCollectible = definitivelyNonCollectible;
    this.failureReason = failureReason;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getPaymentSessionId() {
    return paymentSessionId;
  }

  public String getProviderCode() {
    return providerCode;
  }

  public int getAttemptNumber() {
    return attemptNumber;
  }

  public String getIdempotencyKey() {
    return idempotencyKey;
  }

  public String getProviderReference() {
    return providerReference;
  }

  public void setProviderReference(String providerReference) {
    this.providerReference = providerReference;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public boolean isDefinitivelyNonCollectible() {
    return definitivelyNonCollectible;
  }

  public void setDefinitivelyNonCollectible(boolean definitivelyNonCollectible) {
    this.definitivelyNonCollectible = definitivelyNonCollectible;
  }

  public String getFailureReason() {
    return failureReason;
  }

  public void setFailureReason(String failureReason) {
    this.failureReason = failureReason;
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
