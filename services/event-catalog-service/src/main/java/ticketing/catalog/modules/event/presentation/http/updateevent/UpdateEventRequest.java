package ticketing.catalog.modules.event.presentation.http.updateevent;

import jakarta.validation.constraints.Size;

public record UpdateEventRequest(
    @Size(max = 160) String slug,
    @Size(max = 200) String title,
    String description,
    String status) {}
