package ticketing.catalog.modules.performance.presentation.http.updateperformancedraft;

import java.time.Instant;
import java.util.UUID;

public record UpdatePerformanceDraftRequest(
    UUID venueId,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    Boolean cancellationEnabled,
    Instant cancellationDeadline) {}
