package ticketing.ticketing.modules.ticket.presentation.http.closeperformancegate;

import java.util.UUID;

public record ClosePerformanceGateRequest(UUID messageId, UUID operationId, String reason) {}
