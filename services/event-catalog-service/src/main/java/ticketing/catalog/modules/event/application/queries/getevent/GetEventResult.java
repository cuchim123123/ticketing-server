package ticketing.catalog.modules.event.application.queries.getevent;

import java.time.Instant;
import java.util.UUID;

public record GetEventResult(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
