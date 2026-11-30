package ticketing.catalog.modules.performance.application.commands.updateperformancedraft;

import java.time.Instant;
import java.util.UUID;

public record UpdatePerformanceDraftCommand(
    UUID performanceId,
    UUID venueId,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    Boolean cancellationEnabled,
    Instant cancellationDeadline) {}
