package ticketing.catalog.modules.performance.presentation.http.rescheduleperformance;

import java.time.Instant;
import java.util.UUID;

public record ReschedulePerformanceRequest(
    UUID venueId,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    Boolean cancellationEnabled,
    Instant cancellationDeadline,
    UUID operationId) {}
