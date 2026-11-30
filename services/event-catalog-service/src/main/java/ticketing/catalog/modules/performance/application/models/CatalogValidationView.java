package ticketing.catalog.modules.performance.application.models;

import java.time.Instant;
import java.util.UUID;

public record CatalogValidationView(
    boolean valid,
    UUID eventId,
    UUID performanceId,
    UUID categoryId,
    String performanceStatus,
    String categoryStatus,
    int configuredCapacity,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    boolean cancellationEnabled,
    Instant cancellationDeadline) {}
