package ticketing.admission.modules.waitingroom.domain.entities;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.valueobjects.EntryStatus;

public final class QueueEntry {
  private final UUID id;
  private final UUID campaignId;
  private final UUID customerId;
  private EntryStatus status;
  private final boolean prequeueMember;
  private final Instant joinedAt;
  private Long assignedRank;
  private long version;
  private Instant updatedAt;

  public QueueEntry(
      UUID id,
      UUID campaignId,
      UUID customerId,
      EntryStatus status,
      boolean prequeueMember,
      Instant joinedAt,
      Long assignedRank,
      long version,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id required");
    this.campaignId = Objects.requireNonNull(campaignId, "campaignId required");
    this.customerId = Objects.requireNonNull(customerId, "customerId required");
    this.status = Objects.requireNonNull(status, "status required");
    this.prequeueMember = prequeueMember;
    this.joinedAt = Objects.requireNonNull(joinedAt, "joinedAt required");
    this.assignedRank = assignedRank;
    this.version = version;
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public void assignRankIfUnset(long rank, Instant now) {
    if (this.assignedRank == null) {
      this.assignedRank = rank;
      this.updatedAt = now;
    }
  }

  public void markGranted(Instant now) {
    this.status = EntryStatus.GRANTED;
    this.updatedAt = now;
  }

  public void markConsumed(Instant now) {
    this.status = EntryStatus.CONSUMED;
    this.updatedAt = now;
  }

  public void markExpired(Instant now) {
    this.status = EntryStatus.EXPIRED;
    this.updatedAt = now;
  }

  public void markRevoked(Instant now) {
    this.status = EntryStatus.REVOKED;
    this.updatedAt = now;
  }

  public UUID id() {
    return id;
  }

  public UUID campaignId() {
    return campaignId;
  }

  public UUID customerId() {
    return customerId;
  }

  public EntryStatus status() {
    return status;
  }

  public boolean prequeueMember() {
    return prequeueMember;
  }

  public Instant joinedAt() {
    return joinedAt;
  }

  public Long assignedRank() {
    return assignedRank;
  }

  public long version() {
    return version;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
