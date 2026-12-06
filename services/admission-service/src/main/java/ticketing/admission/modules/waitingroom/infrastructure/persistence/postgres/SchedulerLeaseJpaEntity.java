package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "scheduler_leases")
public class SchedulerLeaseJpaEntity {
  @Id
  @Column(name = "lease_key", nullable = false, length = 128)
  private String leaseKey;

  @Column(name = "holder_id", nullable = false, length = 128)
  private String holderId;

  @Column(name = "lease_until", nullable = false)
  private Instant leaseUntil;

  @Column(name = "fence_epoch", nullable = false)
  private long fenceEpoch;

  protected SchedulerLeaseJpaEntity() {}

  public SchedulerLeaseJpaEntity(String leaseKey, String holderId, Instant leaseUntil) {
    this(leaseKey, holderId, leaseUntil, 1L);
  }

  public SchedulerLeaseJpaEntity(
      String leaseKey, String holderId, Instant leaseUntil, long fenceEpoch) {
    this.leaseKey = leaseKey;
    this.holderId = holderId;
    this.leaseUntil = leaseUntil;
    this.fenceEpoch = fenceEpoch;
  }

  public String getLeaseKey() {
    return leaseKey;
  }

  public String getHolderId() {
    return holderId;
  }

  public void setHolderId(String holderId) {
    this.holderId = holderId;
  }

  public Instant getLeaseUntil() {
    return leaseUntil;
  }

  public void setLeaseUntil(Instant leaseUntil) {
    this.leaseUntil = leaseUntil;
  }

  public long getFenceEpoch() {
    return fenceEpoch;
  }

  public long renew(String holderId, Instant leaseUntil) {
    this.holderId = holderId;
    this.leaseUntil = leaseUntil;
    this.fenceEpoch = this.fenceEpoch + 1L;
    return this.fenceEpoch;
  }
}
