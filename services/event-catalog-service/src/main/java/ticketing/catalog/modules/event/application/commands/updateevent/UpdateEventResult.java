package ticketing.catalog.modules.event.application.commands.updateevent;

import java.time.Instant;
import java.util.UUID;

public record UpdateEventResult(
    UUID eventId,
    String slug,
    String title,
    String description,
    String status,
    long version,
    Instant updatedAt) {}
