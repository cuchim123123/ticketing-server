package ticketing.catalog.modules.performance.application.commands.createperformance;

import java.time.Instant;
import java.util.UUID;

public record CreatePerformanceResult(
    UUID performanceId,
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
    Instant createdAt) {}
