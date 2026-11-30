package ticketing.catalog.modules.event.application.commands.createevent;

import java.time.Instant;
import java.util.UUID;

public record CreateEventResult(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant createdAt) {}
