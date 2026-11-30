package ticketing.ticketing.modules.ticket.presentation.http.registerperformancegate;

import java.time.Instant;
import java.util.UUID;

public record RegisterPerformanceGateResponse(
    UUID performanceId,
    String gateStatus,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    Instant updatedAt) {}
