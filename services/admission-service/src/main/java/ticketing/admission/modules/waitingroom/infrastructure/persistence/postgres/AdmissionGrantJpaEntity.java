package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "admission_grants")
public class AdmissionGrantJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Column(name = "customer_id", nullable = false)
  private UUID customerId;

  @Column(name = "queue_entry_id", nullable = false)
  private UUID queueEntryId;

  @Column(name = "status", nullable = false, length = 24)
  private String status;

  @Column(name = "issued_at", nullable = false)
  private Instant issuedAt;

  @Column(name = "expires_at", nullable = false)
  private Instant expiresAt;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  protected AdmissionGrantJpaEntity() {}

  public AdmissionGrantJpaEntity(
      UUID id,
      UUID campaignId,
      UUID customerId,
      UUID queueEntryId,
      String status,
      Instant issuedAt,
      Instant expiresAt,
      long version) {
    this.id = id;
    this.campaignId = campaignId;
    this.customerId = customerId;
    this.queueEntryId = queueEntryId;
    this.status = status;
    this.issuedAt = issuedAt;
    this.expiresAt = expiresAt;
    this.version = version;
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

  public UUID getQueueEntryId() {
    return queueEntryId;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public Instant getIssuedAt() {
    return issuedAt;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public long getVersion() {
    return version;
  }
}
