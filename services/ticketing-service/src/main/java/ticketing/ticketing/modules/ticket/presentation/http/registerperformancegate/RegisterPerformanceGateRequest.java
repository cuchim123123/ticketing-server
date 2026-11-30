package ticketing.ticketing.modules.ticket.presentation.http.registerperformancegate;

import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

public record RegisterPerformanceGateRequest(
    @NotNull UUID performanceId,
    @NotNull Instant checkInOpensAt,
    @NotNull Instant checkInClosesAt,
    boolean cancellationEnabled,
    Instant cancellationDeadline) {}
