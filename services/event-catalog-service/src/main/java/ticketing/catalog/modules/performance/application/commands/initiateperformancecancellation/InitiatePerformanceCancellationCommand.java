package ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation;

import java.util.UUID;

public record InitiatePerformanceCancellationCommand(
    UUID performanceId, String reason, UUID operationId) {}
