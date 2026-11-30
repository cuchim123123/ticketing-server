package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "queue_entries")
public class QueueEntryJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Column(name = "customer_id", nullable = false)
  private UUID customerId;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "prequeue_member", nullable = false)
  private boolean prequeueMember;

  @Column(name = "joined_at", nullable = false)
  private Instant joinedAt;

  @Column(name = "assigned_rank")
  private Long assignedRank;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected QueueEntryJpaEntity() {}

  public QueueEntryJpaEntity(
      UUID id,
      UUID campaignId,
      UUID customerId,
      String status,
      boolean prequeueMember,
      Instant joinedAt,
      Long assignedRank,
      long version,
      Instant updatedAt) {
    this.id = id;
    this.campaignId = campaignId;
    this.customerId = customerId;
    this.status = status;
    this.prequeueMember = prequeueMember;
    this.joinedAt = joinedAt;
    this.assignedRank = assignedRank;
    this.version = version;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getCampaignId() {
    return campaignId;
  }

  public UUID getCustomerId() {
    return customerId;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public boolean isPrequeueMember() {
    return prequeueMember;
  }

  public Instant getJoinedAt() {
    return joinedAt;
  }

  public Long getAssignedRank() {
    return assignedRank;
  }

  public void setAssignedRank(Long assignedRank) {
    this.assignedRank = assignedRank;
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
