package ticketing.catalog.modules.performance.application.commands.configureticketcategory;

import java.time.Instant;
import java.util.UUID;

public record ConfigureTicketCategoryResult(
    UUID categoryId,
    UUID performanceId,
    String code,
    String name,
    int configuredCapacity,
    String status,
    long version,
    Instant createdAt) {}
