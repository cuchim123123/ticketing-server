package ticketing.catalog.modules.event.presentation.http.createevent;

import java.time.Instant;
import java.util.UUID;

public record CreateEventResponse(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt) {}
