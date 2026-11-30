package ticketing.ticketing.modules.ticket.domain.aggregates;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;

public final class PerformanceGate {
  private final UUID performanceId;
  private GateStatus gateStatus;
  private Instant checkInOpensAt;
  private Instant checkInClosesAt;
  private boolean cancellationEnabled;
  private Instant cancellationDeadline;
  private final long version;
  private Instant updatedAt;

  public PerformanceGate(
      UUID performanceId,
      GateStatus gateStatus,
      Instant checkInOpensAt,
      Instant checkInClosesAt,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      long version,
      Instant updatedAt) {
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.gateStatus = Objects.requireNonNull(gateStatus, "gateStatus required");
    this.checkInOpensAt = Objects.requireNonNull(checkInOpensAt, "checkInOpensAt required");
    this.checkInClosesAt = Objects.requireNonNull(checkInClosesAt, "checkInClosesAt required");
    if (!checkInOpensAt.isBefore(checkInClosesAt)) {
      throw new TicketingDomainException(
          "INVALID_CHECKIN_WINDOW", "checkInOpensAt must be strictly before checkInClosesAt");
    }
    this.cancellationEnabled = cancellationEnabled;
    this.cancellationDeadline = cancellationDeadline;
    this.version = version;
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public boolean isCheckInOpenAt(Instant now) {
    return gateStatus == GateStatus.OPEN
        && !now.isBefore(checkInOpensAt)
        && now.isBefore(checkInClosesAt);
  }

  public boolean canAcceptOrdinaryCancellationAt(Instant now) {
    return gateStatus == GateStatus.OPEN
        && cancellationEnabled
        && cancellationDeadline != null
        && now.isBefore(cancellationDeadline);
  }

  public void closeGate(Instant now) {
    this.gateStatus = GateStatus.CLOSED;
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public void updatePolicy(
      Instant newOpens,
      Instant newCloses,
      boolean newCancelEnabled,
      Instant newCancelDeadline,
      Instant now) {
    if (!newOpens.isBefore(newCloses)) {
      throw new TicketingDomainException("INVALID_CHECKIN_WINDOW", "opens must precede closes");
    }
    this.checkInOpensAt = newOpens;
    this.checkInClosesAt = newCloses;
    this.cancellationEnabled = newCancelEnabled;
    this.cancellationDeadline = newCancelDeadline;
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public UUID performanceId() {
    return performanceId;
  }

  public GateStatus gateStatus() {
    return gateStatus;
  }

  public Instant checkInOpensAt() {
    return checkInOpensAt;
  }

  public Instant checkInClosesAt() {
    return checkInClosesAt;
  }

  public boolean cancellationEnabled() {
    return cancellationEnabled;
  }

  public Instant cancellationDeadline() {
    return cancellationDeadline;
  }

  public long version() {
    return version;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
