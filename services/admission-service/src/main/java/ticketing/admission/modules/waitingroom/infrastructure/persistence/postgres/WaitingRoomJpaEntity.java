package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "waiting_rooms")
public class WaitingRoomJpaEntity {
  @Id
  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Column(name = "queue_order_policy", nullable = false, length = 40)
  private String queueOrderPolicy;

  @Column(name = "prequeue_opens_at")
  private Instant prequeueOpensAt;

  @Column(name = "sales_starts_at", nullable = false)
  private Instant salesStartsAt;

  @Column(name = "sales_ends_at", nullable = false)
  private Instant salesEndsAt;

  @Column(name = "permit_ttl_seconds", nullable = false)
  private int permitTtlSeconds;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "cohort_frozen", nullable = false)
  private boolean cohortFrozen;

  @Column(name = "freeze_seed_hex", length = 128)
  private String freezeSeedHex;

  @Column(name = "frozen_at")
  private Instant frozenAt;

  @Column(name = "served_position", nullable = false)
  private long servedPosition;

  @Column(name = "next_rank", nullable = false)
  private long nextRank;

  @Column(name = "effective_revision", nullable = false)
  private long effectiveRevision;

  @Column(name = "visibility", nullable = false, length = 24)
  private String visibility = "PUBLIC";

  @Column(name = "eligible_group_ids", nullable = false)
  private String eligibleGroupIds = "";

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected WaitingRoomJpaEntity() {}

  public WaitingRoomJpaEntity(
      UUID campaignId,
      String queueOrderPolicy,
      Instant prequeueOpensAt,
      Instant salesStartsAt,
      Instant salesEndsAt,
      int permitTtlSeconds,
      String status,
      boolean cohortFrozen,
      String freezeSeedHex,
      Instant frozenAt,
      long servedPosition,
      long nextRank,
      long effectiveRevision,
      String visibility,
      String eligibleGroupIds,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.campaignId = campaignId;
    this.queueOrderPolicy = queueOrderPolicy;
    this.prequeueOpensAt = prequeueOpensAt;
    this.salesStartsAt = salesStartsAt;
    this.salesEndsAt = salesEndsAt;
    this.permitTtlSeconds = permitTtlSeconds;
    this.status = status;
    this.cohortFrozen = cohortFrozen;
    this.freezeSeedHex = freezeSeedHex;
    this.frozenAt = frozenAt;
    this.servedPosition = servedPosition;
    this.nextRank = nextRank;
    this.effectiveRevision = effectiveRevision;
    this.visibility = visibility == null || visibility.isBlank() ? "PUBLIC" : visibility;
    this.eligibleGroupIds = eligibleGroupIds == null ? "" : eligibleGroupIds;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public String getVisibility() {
    return visibility == null ? "PUBLIC" : visibility;
  }

  public String getEligibleGroupIds() {
    return eligibleGroupIds == null ? "" : eligibleGroupIds;
  }

  public UUID getCampaignId() {
    return campaignId;
  }

  public String getQueueOrderPolicy() {
    return queueOrderPolicy;
  }

  public Instant getPrequeueOpensAt() {
    return prequeueOpensAt;
  }

  public Instant getSalesStartsAt() {
    return salesStartsAt;
  }

  public Instant getSalesEndsAt() {
    return salesEndsAt;
  }

  public int getPermitTtlSeconds() {
    return permitTtlSeconds;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public boolean isCohortFrozen() {
    return cohortFrozen;
  }

  public void setCohortFrozen(boolean cohortFrozen) {
    this.cohortFrozen = cohortFrozen;
  }

  public String getFreezeSeedHex() {
    return freezeSeedHex;
  }

  public void setFreezeSeedHex(String freezeSeedHex) {
    this.freezeSeedHex = freezeSeedHex;
  }

  public Instant getFrozenAt() {
    return frozenAt;
  }

  public void setFrozenAt(Instant frozenAt) {
    this.frozenAt = frozenAt;
  }

  public long getServedPosition() {
    return servedPosition;
  }

  public void setServedPosition(long servedPosition) {
    this.servedPosition = servedPosition;
  }

  public long getNextRank() {
    return nextRank;
  }

  public void setNextRank(long nextRank) {
    this.nextRank = nextRank;
  }

  public long getEffectiveRevision() {
    return effectiveRevision;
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
