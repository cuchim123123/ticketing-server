package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "campaign_revisions")
public class CampaignRevisionJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Column(name = "revision", nullable = false)
  private long revision;

  @Column(name = "snapshot_json", nullable = false)
  private String snapshotJson;

  @Column(name = "recorded_at", nullable = false)
  private Instant recordedAt;

  protected CampaignRevisionJpaEntity() {}

  public CampaignRevisionJpaEntity(
      UUID id, UUID campaignId, long revision, String snapshotJson, Instant recordedAt) {
    this.id = id;
    this.campaignId = campaignId;
    this.revision = revision;
    this.snapshotJson = snapshotJson;
    this.recordedAt = recordedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getCampaignId() {
    return campaignId;
  }

  public long getRevision() {
    return revision;
  }

  public String getSnapshotJson() {
    return snapshotJson;
  }

  public Instant getRecordedAt() {
    return recordedAt;
  }
}
