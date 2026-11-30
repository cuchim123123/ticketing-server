package ticketing.catalog.modules.event.presentation.http.getevent;

import java.time.Instant;
import java.util.UUID;

public record GetEventResponse(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt) {}
