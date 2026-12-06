package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "scheduler_leases")
public class PaymentSchedulerLeaseJpaEntity {
  @Id
  @Column(name = "lease_name", nullable = false, length = 96)
  private String leaseName;

  @Column(name = "owner_id", nullable = false, length = 128)
  private String ownerId;

  @Column(name = "expires_at", nullable = false)
  private Instant expiresAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  @Column(name = "fence_epoch", nullable = false)
  private long fenceEpoch;

  protected PaymentSchedulerLeaseJpaEntity() {}

  public PaymentSchedulerLeaseJpaEntity(
      String leaseName, String ownerId, Instant expiresAt, Instant updatedAt) {
    this(leaseName, ownerId, expiresAt, updatedAt, 1L);
  }

  public PaymentSchedulerLeaseJpaEntity(
      String leaseName, String ownerId, Instant expiresAt, Instant updatedAt, long fenceEpoch) {
    this.leaseName = leaseName;
    this.ownerId = ownerId;
    this.expiresAt = expiresAt;
    this.updatedAt = updatedAt;
    this.fenceEpoch = fenceEpoch;
  }

  public String getLeaseName() {
    return leaseName;
  }

  public String getOwnerId() {
    return ownerId;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public long getFenceEpoch() {
    return fenceEpoch;
  }

  public long renew(String ownerId, Instant expiresAt, Instant updatedAt) {
    this.ownerId = ownerId;
    this.expiresAt = expiresAt;
    this.updatedAt = updatedAt;
    this.fenceEpoch = this.fenceEpoch + 1L;
    return this.fenceEpoch;
  }
}
