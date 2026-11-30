package ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft;

import java.time.Instant;
import java.util.UUID;

public record AmendTicketCategoryDraftResult(
    UUID categoryId,
    UUID performanceId,
    String code,
    String name,
    int configuredCapacity,
    String status,
    long version,
    Instant updatedAt) {}
