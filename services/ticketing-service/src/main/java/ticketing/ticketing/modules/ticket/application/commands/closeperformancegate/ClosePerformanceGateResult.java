package ticketing.ticketing.modules.ticket.application.commands.closeperformancegate;

import java.time.Instant;
import java.util.UUID;

public record ClosePerformanceGateResult(
    UUID performanceId,
    String gateStatus,
    int blockedEntitlements,
    int blockedTickets,
    Instant updatedAt) {}
