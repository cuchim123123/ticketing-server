package ticketing.catalog.modules.venue.presentation.http.createvenue;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateVenueRequest(
    @NotBlank @Size(max = 200) String name,
    @NotBlank @Size(max = 400) String address,
    @NotBlank @Size(max = 64) String timezone) {}
