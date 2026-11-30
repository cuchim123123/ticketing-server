package ticketing.projection.modules.readmodel.application.commands.applycatalogevent;

import java.util.UUID;

public record ApplyCatalogEventCommand(
    UUID eventId,
    UUID sourceEventId,
    String slug,
    String title,
    String status,
    long sourceVersion) {}
