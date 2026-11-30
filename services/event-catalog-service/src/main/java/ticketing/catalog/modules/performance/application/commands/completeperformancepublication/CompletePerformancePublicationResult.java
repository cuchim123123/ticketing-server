package ticketing.catalog.modules.performance.application.commands.completeperformancepublication;

import java.time.Instant;
import java.util.UUID;

public record CompletePerformancePublicationResult(
    UUID performanceId, String status, boolean duplicateDelivery, Instant updatedAt) {}
