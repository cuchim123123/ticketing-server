package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "performance_payment_gates")
public class PerformancePaymentGateJpaEntity {
  @Id
  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "gate_status", nullable = false, length = 16)
  private String gateStatus;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected PerformancePaymentGateJpaEntity() {}

  public PerformancePaymentGateJpaEntity(UUID performanceId, String gateStatus, Instant updatedAt) {
    this.performanceId = performanceId;
    this.gateStatus = gateStatus;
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

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }
}
