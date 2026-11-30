package ticketing.catalog.modules.performance.application.commands.publishperformance;

import java.util.UUID;

public record PublishPerformanceCommand(UUID performanceId, UUID operationId) {}
