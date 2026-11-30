package ticketing.ticketing.modules.ticket.application.commands.closeperformancegate;

import java.util.UUID;

public record ClosePerformanceGateCommand(
    UUID performanceId, UUID messageId, UUID operationId, String reason) {}
