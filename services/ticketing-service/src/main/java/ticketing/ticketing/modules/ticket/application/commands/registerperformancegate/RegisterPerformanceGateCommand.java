package ticketing.ticketing.modules.ticket.application.commands.registerperformancegate;

import java.time.Instant;
import java.util.UUID;

public record RegisterPerformanceGateCommand(
    UUID performanceId,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    boolean cancellationEnabled,
    Instant cancellationDeadline,
    UUID messageId,
    UUID operationId) {
  public RegisterPerformanceGateCommand(
      UUID performanceId,
      Instant checkInOpensAt,
      Instant checkInClosesAt,
      boolean cancellationEnabled,
      Instant cancellationDeadline) {
    this(
        performanceId,
        checkInOpensAt,
        checkInClosesAt,
        cancellationEnabled,
        cancellationDeadline,
        null,
        null);
  }
}
