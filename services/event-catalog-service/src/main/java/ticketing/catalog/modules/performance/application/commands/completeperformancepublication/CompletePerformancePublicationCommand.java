package ticketing.catalog.modules.performance.application.commands.completeperformancepublication;

import java.util.UUID;

public record CompletePerformancePublicationCommand(
    UUID performanceId, UUID messageId, UUID operationId, String producer) {}
