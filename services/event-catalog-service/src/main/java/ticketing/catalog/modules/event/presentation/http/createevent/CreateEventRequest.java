package ticketing.catalog.modules.event.presentation.http.createevent;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateEventRequest(
    @NotBlank @Size(max = 160) String slug,
    @NotBlank @Size(max = 200) String title,
    String description) {}
