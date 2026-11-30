package ticketing.catalog.modules.performance.presentation.http.updateperformancedraft;

import java.time.Instant;
import java.util.UUID;

public record UpdatePerformanceDraftResponse(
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
    Instant updatedAt) {}
