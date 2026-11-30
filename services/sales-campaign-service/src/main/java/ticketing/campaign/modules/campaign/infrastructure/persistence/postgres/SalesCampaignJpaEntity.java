package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "sales_campaigns")
public class SalesCampaignJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "event_id", nullable = false)
  private UUID eventId;

  @Column(name = "name", nullable = false, length = 200)
  private String name;

  @Column(name = "visibility", nullable = false, length = 16)
  private String visibility;

  @Column(name = "starts_at", nullable = false)
  private Instant startsAt;

  @Column(name = "ends_at", nullable = false)
  private Instant endsAt;

  @Column(name = "admission_mode", nullable = false, length = 16)
  private String admissionMode;

  @Column(name = "queue_order_policy", length = 40)
  private String queueOrderPolicy;

  @Column(name = "prequeue_opens_at")
  private Instant prequeueOpensAt;

  @Column(name = "permit_ttl_seconds", nullable = false)
  private int permitTtlSeconds;

  @Column(name = "customer_limit", nullable = false)
  private int customerLimit;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "revision", nullable = false)
  private long revision;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected SalesCampaignJpaEntity() {}

  public SalesCampaignJpaEntity(
      UUID id,
      UUID eventId,
      String name,
      String visibility,
      Instant startsAt,
      Instant endsAt,
      String admissionMode,
      String queueOrderPolicy,
      Instant prequeueOpensAt,
      int permitTtlSeconds,
      int customerLimit,
      String status,
      long revision,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = id;
    this.eventId = eventId;
    this.name = name;
    this.visibility = visibility;
    this.startsAt = startsAt;
    this.endsAt = endsAt;
    this.admissionMode = admissionMode;
    this.queueOrderPolicy = queueOrderPolicy;
    this.prequeueOpensAt = prequeueOpensAt;
    this.permitTtlSeconds = permitTtlSeconds;
    this.customerLimit = customerLimit;
    this.status = status;
    this.revision = revision;
    this.version = version;
    this.createdAt = createdAt;
    this.updatedAt = updatedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getEventId() {
    return eventId;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getVisibility() {
    return visibility;
  }

  public void setVisibility(String visibility) {
    this.visibility = visibility;
  }

  public Instant getStartsAt() {
    return startsAt;
  }

  public void setStartsAt(Instant startsAt) {
    this.startsAt = startsAt;
  }

  public Instant getEndsAt() {
    return endsAt;
  }

  public void setEndsAt(Instant endsAt) {
    this.endsAt = endsAt;
  }

  public String getAdmissionMode() {
    return admissionMode;
  }

  public void setAdmissionMode(String admissionMode) {
    this.admissionMode = admissionMode;
  }

  public String getQueueOrderPolicy() {
    return queueOrderPolicy;
  }

  public void setQueueOrderPolicy(String queueOrderPolicy) {
    this.queueOrderPolicy = queueOrderPolicy;
  }

  public Instant getPrequeueOpensAt() {
    return prequeueOpensAt;
  }

  public void setPrequeueOpensAt(Instant prequeueOpensAt) {
    this.prequeueOpensAt = prequeueOpensAt;
  }

  public int getPermitTtlSeconds() {
    return permitTtlSeconds;
  }

  public void setPermitTtlSeconds(int permitTtlSeconds) {
    this.permitTtlSeconds = permitTtlSeconds;
  }

  public int getCustomerLimit() {
    return customerLimit;
  }

  public void setCustomerLimit(int customerLimit) {
    this.customerLimit = customerLimit;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public long getRevision() {
    return revision;
  }

  public void setRevision(long revision) {
    this.revision = revision;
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
