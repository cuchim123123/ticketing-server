package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inbox_group_barriers")
public class AdmissionInboxGroupBarrierJpaEntity {
  @Id
  @Column(name = "group_key", nullable = false, length = 160)
  private String groupKey;

  @Column(name = "quarantined", nullable = false)
  private boolean quarantined;

  @Column(name = "poison_message_id")
  private UUID poisonMessageId;

  @Column(name = "command_type", length = 128)
  private String commandType;

  @Column(name = "reason", columnDefinition = "TEXT")
  private String reason;

  @Column(name = "quarantined_at")
  private Instant quarantinedAt;

  protected AdmissionInboxGroupBarrierJpaEntity() {}

  public String getGroupKey() {
    return groupKey;
  }

  public boolean isQuarantined() {
    return quarantined;
  }

  public UUID getPoisonMessageId() {
    return poisonMessageId;
  }

  public String getCommandType() {
    return commandType;
  }

  public String getReason() {
    return reason;
  }

  public Instant getQuarantinedAt() {
    return quarantinedAt;
  }
}
