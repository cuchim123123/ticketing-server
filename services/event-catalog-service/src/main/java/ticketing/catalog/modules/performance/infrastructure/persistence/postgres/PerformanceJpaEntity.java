package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "performances")
public class PerformanceJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "event_id", nullable = false)
  private UUID eventId;

  @Column(name = "venue_id", nullable = false)
  private UUID venueId;

  @Column(name = "starts_at", nullable = false)
  private Instant startsAt;

  @Column(name = "ends_at", nullable = false)
  private Instant endsAt;

  @Column(name = "last_sellable_at", nullable = false)
  private Instant lastSellableAt;

  @Column(name = "check_in_opens_at", nullable = false)
  private Instant checkInOpensAt;

  @Column(name = "check_in_closes_at", nullable = false)
  private Instant checkInClosesAt;

  @Column(name = "cancellation_enabled", nullable = false)
  private boolean cancellationEnabled;

  @Column(name = "cancellation_deadline")
  private Instant cancellationDeadline;

  @Column(name = "status", nullable = false, length = 32)
  private String status;

  @Version
  @Column(name = "version", nullable = false)
  private long version;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected PerformanceJpaEntity() {}

  public PerformanceJpaEntity(
      UUID id,
      UUID eventId,
      UUID venueId,
      Instant startsAt,
      Instant endsAt,
      Instant lastSellableAt,
      Instant checkInOpensAt,
      Instant checkInClosesAt,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      String status,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = id;
    this.eventId = eventId;
    this.venueId = venueId;
    this.startsAt = startsAt;
    this.endsAt = endsAt;
    this.lastSellableAt = lastSellableAt;
    this.checkInOpensAt = checkInOpensAt;
    this.checkInClosesAt = checkInClosesAt;
    this.cancellationEnabled = cancellationEnabled;
    this.cancellationDeadline = cancellationDeadline;
    this.status = status;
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

  public UUID getVenueId() {
    return venueId;
  }

  public void setVenueId(UUID venueId) {
    this.venueId = venueId;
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

  public Instant getLastSellableAt() {
    return lastSellableAt;
  }

  public void setLastSellableAt(Instant lastSellableAt) {
    this.lastSellableAt = lastSellableAt;
  }

  public Instant getCheckInOpensAt() {
    return checkInOpensAt;
  }

  public void setCheckInOpensAt(Instant checkInOpensAt) {
    this.checkInOpensAt = checkInOpensAt;
  }

  public Instant getCheckInClosesAt() {
    return checkInClosesAt;
  }

  public void setCheckInClosesAt(Instant checkInClosesAt) {
    this.checkInClosesAt = checkInClosesAt;
  }

  public boolean isCancellationEnabled() {
    return cancellationEnabled;
  }

  public void setCancellationEnabled(boolean cancellationEnabled) {
    this.cancellationEnabled = cancellationEnabled;
  }

  public Instant getCancellationDeadline() {
    return cancellationDeadline;
  }

  public void setCancellationDeadline(Instant cancellationDeadline) {
    this.cancellationDeadline = cancellationDeadline;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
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
