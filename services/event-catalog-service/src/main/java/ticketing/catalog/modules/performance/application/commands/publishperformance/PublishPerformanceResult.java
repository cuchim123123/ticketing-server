package ticketing.catalog.modules.performance.application.commands.publishperformance;

import java.time.Instant;
import java.util.UUID;

public record PublishPerformanceResult(
    UUID performanceId,
    String status,
    UUID operationId,
    int activeCategoryCount,
    Instant updatedAt) {}
