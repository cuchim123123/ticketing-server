package ticketing.catalog.modules.performance.presentation.http.publishperformance;

import java.time.Instant;
import java.util.UUID;

public record PublishPerformanceResponse(
    UUID performanceId,
    String status,
    UUID operationId,
    int activeCategoryCount,
    Instant updatedAt) {}
