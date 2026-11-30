package ticketing.catalog.modules.performance.presentation.http.completeperformancepublication;

import java.time.Instant;
import java.util.UUID;

public record CompletePerformancePublicationResponse(
    UUID performanceId, String status, boolean duplicateDelivery, Instant updatedAt) {}
