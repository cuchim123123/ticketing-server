package ticketing.catalog.modules.performance.presentation.http.createperformance;

import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

public record CreatePerformanceRequest(
    @NotNull UUID venueId,
    @NotNull Instant startsAt,
    @NotNull Instant endsAt,
    Instant lastSellableAt,
    @NotNull Instant checkInOpensAt,
    @NotNull Instant checkInClosesAt,
    boolean cancellationEnabled,
    Instant cancellationDeadline) {}
