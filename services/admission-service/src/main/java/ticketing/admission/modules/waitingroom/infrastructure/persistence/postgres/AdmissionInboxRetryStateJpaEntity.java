package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inbox_retry_state")
public class AdmissionInboxRetryStateJpaEntity {
  @Id
  @Column(name = "message_id", nullable = false)
  private UUID messageId;

  @Column(name = "group_key", nullable = false, length = 160)
  private String groupKey;

  @Column(name = "attempt_count", nullable = false)
  private int attemptCount;

  @Column(name = "last_error", columnDefinition = "TEXT")
  private String lastError;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected AdmissionInboxRetryStateJpaEntity() {}

  public UUID getMessageId() {
    return messageId;
  }

  public String getGroupKey() {
    return groupKey;
  }

  public int getAttemptCount() {
    return attemptCount;
  }

  public String getLastError() {
    return lastError;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }
}
