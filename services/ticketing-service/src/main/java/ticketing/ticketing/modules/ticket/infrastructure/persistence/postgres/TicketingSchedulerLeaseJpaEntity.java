package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "scheduler_leases")
public class TicketingSchedulerLeaseJpaEntity {
  @Id
  @Column(name = "lease_name", nullable = false, length = 96)
  private String leaseName;

  @Column(name = "owner_id", nullable = false, length = 128)
  private String ownerId;

  @Column(name = "expires_at", nullable = false)
  private Instant expiresAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected TicketingSchedulerLeaseJpaEntity() {}

  public TicketingSchedulerLeaseJpaEntity(
      String leaseName, String ownerId, Instant expiresAt, Instant updatedAt) {
    this.leaseName = leaseName;
    this.ownerId = ownerId;
    this.expiresAt = expiresAt;
    this.updatedAt = updatedAt;
  }

  public String getOwnerId() {
    return ownerId;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void renew(String ownerId, Instant expiresAt, Instant updatedAt) {
    this.ownerId = ownerId;
    this.expiresAt = expiresAt;
    this.updatedAt = updatedAt;
  }
}
