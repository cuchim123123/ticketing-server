package ticketing.projection.modules.readmodel.presentation.http.applycatalogevent;

import java.util.UUID;

public record ApplyCatalogEventResponse(
    UUID sourceEventId, boolean applied, boolean duplicateEvent, long activeGeneration) {}
