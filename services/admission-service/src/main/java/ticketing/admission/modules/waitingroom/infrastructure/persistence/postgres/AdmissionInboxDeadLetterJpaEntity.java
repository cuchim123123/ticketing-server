package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inbox_dead_letters")
public class AdmissionInboxDeadLetterJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "message_id", nullable = false)
  private UUID messageId;

  @Column(name = "group_key", nullable = false, length = 160)
  private String groupKey;

  @Column(name = "command_type", nullable = false, length = 128)
  private String commandType;

  @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
  private String payloadJson;

  @Column(name = "reason", nullable = false, columnDefinition = "TEXT")
  private String reason;

  @Column(name = "stage_order", insertable = false, updatable = false)
  private Long stageOrder;

  @Column(name = "staged_at", nullable = false)
  private Instant stagedAt;

  protected AdmissionInboxDeadLetterJpaEntity() {}

  public AdmissionInboxDeadLetterJpaEntity(
      UUID id,
      UUID messageId,
      String groupKey,
      String commandType,
      String payloadJson,
      String reason,
      Instant stagedAt) {
    this.id = id;
    this.messageId = messageId;
    this.groupKey = groupKey;
    this.commandType = commandType;
    this.payloadJson = payloadJson;
    this.reason = reason;
    this.stagedAt = stagedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getMessageId() {
    return messageId;
  }

  public String getGroupKey() {
    return groupKey;
  }

  public String getCommandType() {
    return commandType;
  }

  public String getPayloadJson() {
    return payloadJson;
  }

  public String getReason() {
    return reason;
  }

  public Long getStageOrder() {
    return stageOrder;
  }

  public Instant getStagedAt() {
    return stagedAt;
  }
}
