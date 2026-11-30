package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "booking_timeline_events")
public class BookingTimelineJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "event_type", nullable = false, length = 96)
  private String eventType;

  @Column(name = "detail", nullable = false, columnDefinition = "TEXT")
  private String detail;

  @Column(name = "occurred_at", nullable = false)
  private Instant occurredAt;

  protected BookingTimelineJpaEntity() {}

  public BookingTimelineJpaEntity(
      UUID id, UUID bookingId, String eventType, String detail, Instant occurredAt) {
    this.id = id;
    this.bookingId = bookingId;
    this.eventType = eventType;
    this.detail = detail;
    this.occurredAt = occurredAt;
  }

  public UUID getId() {
    return id;
  }

  public String getEventType() {
    return eventType;
  }

  public String getDetail() {
    return detail;
  }

  public Instant getOccurredAt() {
    return occurredAt;
  }
}
