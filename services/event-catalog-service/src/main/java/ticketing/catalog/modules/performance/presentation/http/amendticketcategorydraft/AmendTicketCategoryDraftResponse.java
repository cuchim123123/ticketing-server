package ticketing.catalog.modules.performance.presentation.http.amendticketcategorydraft;

import java.time.Instant;
import java.util.UUID;

public record AmendTicketCategoryDraftResponse(
    UUID categoryId,
    UUID performanceId,
    String code,
    String name,
    int configuredCapacity,
    String status,
    long version,
    Instant updatedAt) {}
