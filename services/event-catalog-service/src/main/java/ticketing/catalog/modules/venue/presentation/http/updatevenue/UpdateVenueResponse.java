package ticketing.catalog.modules.venue.presentation.http.updatevenue;

import java.util.UUID;

public record UpdateVenueResponse(
    UUID venueId, String name, String address, String timezone, String status, long version) {}
