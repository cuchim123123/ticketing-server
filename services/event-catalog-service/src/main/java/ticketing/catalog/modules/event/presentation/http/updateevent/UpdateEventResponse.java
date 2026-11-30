package ticketing.catalog.modules.event.presentation.http.updateevent;

import java.time.Instant;
import java.util.UUID;

public record UpdateEventResponse(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant updatedAt) {}
