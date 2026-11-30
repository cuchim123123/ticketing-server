package ticketing.catalog.modules.venue.presentation.http.updatevenue;

import jakarta.validation.constraints.Size;

public record UpdateVenueRequest(
    @Size(min = 1, max = 200) String name,
    @Size(min = 1, max = 400) String address,
    @Size(min = 1, max = 64) String timezone,
    String status) {}
