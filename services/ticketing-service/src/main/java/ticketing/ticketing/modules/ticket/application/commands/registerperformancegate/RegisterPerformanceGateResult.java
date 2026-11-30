package ticketing.ticketing.modules.ticket.application.commands.registerperformancegate;

import java.time.Instant;
import java.util.UUID;

public record RegisterPerformanceGateResult(
    UUID performanceId,
    String gateStatus,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    Instant updatedAt) {}
