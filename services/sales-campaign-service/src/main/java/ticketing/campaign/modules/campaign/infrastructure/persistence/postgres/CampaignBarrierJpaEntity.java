package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "campaign_barriers")
@IdClass(CampaignBarrierJpaEntity.BarrierKey.class)
public class CampaignBarrierJpaEntity {
  @Id
  @Column(name = "campaign_id", nullable = false)
  private UUID campaignId;

  @Id
  @Column(name = "revision", nullable = false)
  private long revision;

  @Id
  @Column(name = "participant", nullable = false, length = 64)
  private String participant;

  @Column(name = "operation_id", nullable = false)
  private UUID operationId;

  @Column(name = "acknowledged_at", nullable = false)
  private Instant acknowledgedAt;

  protected CampaignBarrierJpaEntity() {}

  public CampaignBarrierJpaEntity(
      UUID campaignId,
      long revision,
      String participant,
      UUID operationId,
      Instant acknowledgedAt) {
    this.campaignId = campaignId;
    this.revision = revision;
    this.participant = participant;
    this.operationId = operationId;
    this.acknowledgedAt = acknowledgedAt;
  }

  public String getParticipant() {
    return participant;
  }

  public static final class BarrierKey implements Serializable {
    private static final long serialVersionUID = 1L;
    private UUID campaignId;
    private long revision;
    private String participant;

    public BarrierKey() {}

    public BarrierKey(UUID campaignId, long revision, String participant) {
      this.campaignId = campaignId;
      this.revision = revision;
      this.participant = participant;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof BarrierKey key)) {
        return false;
      }
      return revision == key.revision
          && Objects.equals(campaignId, key.campaignId)
          && Objects.equals(participant, key.participant);
    }

    @Override
    public int hashCode() {
      return Objects.hash(campaignId, revision, participant);
    }
  }
}
