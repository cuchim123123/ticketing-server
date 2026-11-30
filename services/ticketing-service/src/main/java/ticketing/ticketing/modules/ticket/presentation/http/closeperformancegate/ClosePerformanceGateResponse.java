package ticketing.ticketing.modules.ticket.presentation.http.closeperformancegate;

import java.time.Instant;
import java.util.UUID;

public record ClosePerformanceGateResponse(
    UUID performanceId,
    String gateStatus,
    int blockedEntitlements,
    int blockedTickets,
    Instant updatedAt) {}
