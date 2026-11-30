package ticketing.ticketing.modules.ticket.domain.entities;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus;

public final class Ticket {
  private final UUID id;
  private final UUID bookingId;
  private final UUID performanceId;
  private final UUID categoryId;
  private final UUID customerId;
  private final int lineIndex;
  private final int ordinal;
  private TicketStatus status;
  private final int credentialVersion;
  private final String credentialKeyId;
  private final String credentialJws;
  private final Instant issuedAt;
  private Instant updatedAt;

  public Ticket(
      UUID id,
      UUID bookingId,
      UUID performanceId,
      UUID categoryId,
      UUID customerId,
      int lineIndex,
      int ordinal,
      TicketStatus status,
      int credentialVersion,
      String credentialKeyId,
      String credentialJws,
      Instant issuedAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id required");
    this.bookingId = Objects.requireNonNull(bookingId, "bookingId required");
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.categoryId = Objects.requireNonNull(categoryId, "categoryId required");
    this.customerId = Objects.requireNonNull(customerId, "customerId required");
    this.lineIndex = lineIndex;
    this.ordinal = ordinal;
    this.status = Objects.requireNonNull(status, "status required");
    this.credentialVersion = credentialVersion;
    this.credentialKeyId = Objects.requireNonNull(credentialKeyId, "credentialKeyId required");
    this.credentialJws = Objects.requireNonNull(credentialJws, "credentialJws required");
    this.issuedAt = Objects.requireNonNull(issuedAt, "issuedAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public void block(Instant now) {
    if (status == TicketStatus.UNUSED) {
      this.status = TicketStatus.BLOCKED;
      this.updatedAt = Objects.requireNonNull(now, "now required");
    }
  }

  public UUID id() {
    return id;
  }

  public UUID bookingId() {
    return bookingId;
  }

  public UUID performanceId() {
    return performanceId;
  }

  public UUID categoryId() {
    return categoryId;
  }

  public UUID customerId() {
    return customerId;
  }

  public int lineIndex() {
    return lineIndex;
  }

  public int ordinal() {
    return ordinal;
  }

  public TicketStatus status() {
    return status;
  }

  public int credentialVersion() {
    return credentialVersion;
  }

  public String credentialKeyId() {
    return credentialKeyId;
  }

  public String credentialJws() {
    return credentialJws;
  }

  public Instant issuedAt() {
    return issuedAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
