package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "cancellation_intents")
public class CancellationIntentJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "booking_id", nullable = false, unique = true)
  private UUID bookingId;

  @Column(name = "intent_type", nullable = false, length = 40)
  private String intentType;

  @Column(name = "requested_at", nullable = false)
  private Instant requestedAt;

  @Column(name = "reason", nullable = false, length = 256)
  private String reason;

  @Column(name = "honored", nullable = false)
  private boolean honored;

  protected CancellationIntentJpaEntity() {}

  public CancellationIntentJpaEntity(
      UUID id,
      UUID bookingId,
      String intentType,
      Instant requestedAt,
      String reason,
      boolean honored) {
    this.id = id;
    this.bookingId = bookingId;
    this.intentType = intentType;
    this.requestedAt = requestedAt;
    this.reason = reason;
    this.honored = honored;
  }

  public UUID getId() {
    return id;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public String getIntentType() {
    return intentType;
  }

  public Instant getRequestedAt() {
    return requestedAt;
  }

  public String getReason() {
    return reason;
  }

  public boolean isHonored() {
    return honored;
  }

  public void setHonored(boolean honored) {
    this.honored = honored;
  }
}
