package ticketing.catalog.modules.event.application.models;

import java.time.Instant;
import java.util.UUID;

public record EventSummary(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
