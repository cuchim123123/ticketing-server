package ticketing.booking.modules.booking.domain.entities;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;

public final class CancellationIntent {
  private final UUID id;
  private final UUID bookingId;
  private final CancellationIntentType intentType;
  private final Instant requestedAt;
  private final String reason;
  private boolean honored;

  public CancellationIntent(
      UUID id,
      UUID bookingId,
      CancellationIntentType intentType,
      Instant requestedAt,
      String reason,
      boolean honored) {
    this.id = Objects.requireNonNull(id, "id required");
    this.bookingId = Objects.requireNonNull(bookingId, "bookingId required");
    this.intentType = Objects.requireNonNull(intentType, "intentType required");
    this.requestedAt = Objects.requireNonNull(requestedAt, "requestedAt required");
    this.reason = Objects.requireNonNull(reason, "reason required");
    this.honored = honored;
  }

  public void markHonored() {
    this.honored = true;
  }

  public UUID id() {
    return id;
  }

  public UUID bookingId() {
    return bookingId;
  }

  public CancellationIntentType intentType() {
    return intentType;
  }

  public Instant requestedAt() {
    return requestedAt;
  }

  public String reason() {
    return reason;
  }

  public boolean honored() {
    return honored;
  }
}
