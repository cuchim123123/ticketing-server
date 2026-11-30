package ticketing.catalog.modules.performance.presentation.http.validatecatalogtarget;

import java.time.Instant;
import java.util.UUID;

public record ValidateCatalogTargetResponse(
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
