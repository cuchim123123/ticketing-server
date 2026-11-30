package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "performance_gates")
public class PerformanceGateJpaEntity {
  @Id
  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "gate_status", nullable = false, length = 16)
  private String gateStatus;

  @Column(name = "check_in_opens_at", nullable = false)
  private Instant checkInOpensAt;

  @Column(name = "check_in_closes_at", nullable = false)
  private Instant checkInClosesAt;

  @Column(name = "cancellation_enabled", nullable = false)
  private boolean cancellationEnabled;

  @Column(name = "cancellation_deadline")
  private Instant cancellationDeadline;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected PerformanceGateJpaEntity() {}

  public PerformanceGateJpaEntity(
      UUID performanceId,
      String gateStatus,
      Instant checkInOpensAt,
      Instant checkInClosesAt,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      long version,
      Instant updatedAt) {
    this.performanceId = performanceId;
    this.gateStatus = gateStatus;
    this.checkInOpensAt = checkInOpensAt;
    this.checkInClosesAt = checkInClosesAt;
    this.cancellationEnabled = cancellationEnabled;
    this.cancellationDeadline = cancellationDeadline;
    this.version = version;
    this.updatedAt = updatedAt;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public String getGateStatus() {
    return gateStatus;
  }

  public void setGateStatus(String gateStatus) {
    this.gateStatus = gateStatus;
  }

  public Instant getCheckInOpensAt() {
    return checkInOpensAt;
  }

  public void setCheckInOpensAt(Instant checkInOpensAt) {
    this.checkInOpensAt = checkInOpensAt;
  }

  public Instant getCheckInClosesAt() {
    return checkInClosesAt;
  }

  public void setCheckInClosesAt(Instant checkInClosesAt) {
    this.checkInClosesAt = checkInClosesAt;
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

  public long getVersion() {
    return version;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }
}
