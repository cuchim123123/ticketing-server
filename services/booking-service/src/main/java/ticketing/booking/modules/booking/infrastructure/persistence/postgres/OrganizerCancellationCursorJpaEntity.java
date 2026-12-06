package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "organizer_cancellation_cursors")
public class OrganizerCancellationCursorJpaEntity {
  @Id
  @Column(name = "performance_id", nullable = false)
  private UUID performanceId;

  @Column(name = "operation_id", nullable = false)
  private UUID operationId;

  @Column(name = "last_booking_id")
  private UUID lastBookingId;

  @Column(name = "completed", nullable = false)
  private boolean completed;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  protected OrganizerCancellationCursorJpaEntity() {}

  public OrganizerCancellationCursorJpaEntity(
      UUID performanceId,
      UUID operationId,
      UUID lastBookingId,
      boolean completed,
      Instant updatedAt) {
    this.performanceId = performanceId;
    this.operationId = operationId;
    this.lastBookingId = lastBookingId;
    this.completed = completed;
    this.updatedAt = updatedAt;
  }

  public UUID getPerformanceId() {
    return performanceId;
  }

  public UUID getOperationId() {
    return operationId;
  }

  public UUID getLastBookingId() {
    return lastBookingId;
  }

  public boolean isCompleted() {
    return completed;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void advance(UUID operationId, UUID lastBookingId, boolean completed, Instant updatedAt) {
    this.operationId = operationId;
    this.lastBookingId = lastBookingId;
    this.completed = completed;
    this.updatedAt = updatedAt;
  }
}
