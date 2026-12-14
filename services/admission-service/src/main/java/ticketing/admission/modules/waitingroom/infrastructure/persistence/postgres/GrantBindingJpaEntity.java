package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "grant_bindings")
public class GrantBindingJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "grant_id", nullable = false)
  private UUID grantId;

  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "lane_id", nullable = false)
  private int laneId;

  @Column(name = "binding_generation", nullable = false)
  private long bindingGeneration;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "signed_evidence")
  private String signedEvidence;

  @Column(name = "revoke_pending", nullable = false)
  private boolean revokePending;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  protected GrantBindingJpaEntity() {}

  public GrantBindingJpaEntity(
      UUID id,
      UUID grantId,
      UUID performanceId,
      int laneId,
      long bindingGeneration,
      String status,
      String signedEvidence,
      boolean revokePending,
      Instant createdAt,
      Instant updatedAt,
      long version) {
    this.id = id;
    this.grantId = grantId;
    this.performanceId = performanceId;
    this.laneId = laneId;
    this.bindingGeneration = bindingGeneration;
    this.status = status;
    this.signedEvidence = signedEvidence;
    this.revokePending = revokePending;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
    this.version = version;
  }

  public boolean isRevokePending() {
    return revokePending;
  }

  public void setRevokePending(boolean revokePending) {
    this.revokePending = revokePending;
  }

  public UUID getId() {
    return id;
  }

  public UUID getGrantId() {
    return grantId;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public int getLaneId() {
    return laneId;
  }

  public long getBindingGeneration() {
    return bindingGeneration;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public String getSignedEvidence() {
    return signedEvidence;
  }

  public void setSignedEvidence(String signedEvidence) {
    this.signedEvidence = signedEvidence;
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

  public long getVersion() {
    return version;
  }
}
