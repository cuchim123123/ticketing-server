package ticketing.projection.modules.readmodel.presentation.http.applycatalogevent;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record ApplyCatalogEventRequest(
    UUID eventId,
    @NotNull UUID sourceEventId,
    @NotBlank String slug,
    @NotBlank String title,
    @NotBlank String status,
    long sourceVersion) {}
