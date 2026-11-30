package ticketing.catalog.modules.performance.application.models;

import java.time.Instant;
import java.util.UUID;

public record TicketCategoryView(
    UUID categoryId,
    String code,
    String name,
    int configuredCapacity,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
