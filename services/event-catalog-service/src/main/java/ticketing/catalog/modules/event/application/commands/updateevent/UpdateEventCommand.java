package ticketing.catalog.modules.event.application.commands.updateevent;

import java.util.UUID;

public record UpdateEventCommand(
    UUID eventId, String slug, String title, String description, String status) {}
