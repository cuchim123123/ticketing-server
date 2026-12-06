package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inbox_retry_state")
public class BookingInboxRetryStateJpaEntity {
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

  protected BookingInboxRetryStateJpaEntity() {}

  public UUID getMessageId() {
    return messageId;
  }

  public int getAttemptCount() {
    return attemptCount;
  }
}
