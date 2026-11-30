package ticketing.projection.modules.readmodel.application.commands.applycatalogevent;

import java.util.UUID;

public record ApplyCatalogEventResult(
    UUID sourceEventId, boolean applied, boolean duplicateEvent, long activeGeneration) {}
