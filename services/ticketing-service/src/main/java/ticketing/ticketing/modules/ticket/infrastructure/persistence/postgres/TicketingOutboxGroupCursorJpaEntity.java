package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "outbox_group_cursors")
public class TicketingOutboxGroupCursorJpaEntity {
  @Id
  @Column(name = "group_key", nullable = false, length = 160)
  private String groupKey;

  @Column(name = "last_issued_seq", nullable = false)
  private long lastIssuedSeq;

  @Column(name = "last_published_seq", nullable = false)
  private long lastPublishedSeq;

  @Column(name = "next_attempt_at", nullable = false)
  private Instant nextAttemptAt;

  @Column(name = "attempt_count", nullable = false)
  private int attemptCount;

  @Column(name = "quarantined", nullable = false)
  private boolean quarantined;

  @Column(name = "last_error", columnDefinition = "TEXT")
  private String lastError;

  @Column(name = "lease_owner", length = 128)
  private String leaseOwner;

  @Column(name = "lease_until")
  private Instant leaseUntil;

  @Column(name = "fence_token", nullable = false)
  private long fenceToken;

  protected TicketingOutboxGroupCursorJpaEntity() {}

  public String getGroupKey() {
    return groupKey;
  }

  public long getLastIssuedSeq() {
    return lastIssuedSeq;
  }

  public long getLastPublishedSeq() {
    return lastPublishedSeq;
  }

  public int getAttemptCount() {
    return attemptCount;
  }

  public long getFenceToken() {
    return fenceToken;
  }
}
