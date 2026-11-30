package ticketing.catalog.modules.performance.presentation.http.configureticketcategory;

import java.time.Instant;
import java.util.UUID;

public record ConfigureTicketCategoryResponse(
    UUID categoryId,
    UUID performanceId,
    String code,
    String name,
    int configuredCapacity,
    String status,
    long version,
    Instant createdAt) {}
