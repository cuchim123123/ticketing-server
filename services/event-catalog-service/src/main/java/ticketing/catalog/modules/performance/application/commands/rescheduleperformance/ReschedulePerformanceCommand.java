package ticketing.catalog.modules.performance.application.commands.rescheduleperformance;

import java.time.Instant;
import java.util.UUID;

public record ReschedulePerformanceCommand(
    UUID performanceId,
    UUID venueId,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    Boolean cancellationEnabled,
    Instant cancellationDeadline,
    UUID operationId) {}
