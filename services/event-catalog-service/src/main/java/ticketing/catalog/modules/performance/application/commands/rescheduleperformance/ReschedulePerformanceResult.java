package ticketing.catalog.modules.performance.application.commands.rescheduleperformance;

import java.time.Instant;
import java.util.UUID;

public record ReschedulePerformanceResult(
    UUID performanceId,
    UUID venueId,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    String status,
    long version,
    Instant updatedAt) {}
