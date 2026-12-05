package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "scheduler_leases")
public class BookingSchedulerLeaseJpaEntity {
  @Id
  @Column(name = "lease_key", nullable = false, length = 128)
  private String leaseKey;

  @Column(name = "holder_id", nullable = false, length = 128)
  private String holderId;

  @Column(name = "lease_until", nullable = false)
  private Instant leaseUntil;

  protected BookingSchedulerLeaseJpaEntity() {}

  public BookingSchedulerLeaseJpaEntity(String leaseKey, String holderId, Instant leaseUntil) {
    this.leaseKey = leaseKey;
    this.holderId = holderId;
    this.leaseUntil = leaseUntil;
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
}
