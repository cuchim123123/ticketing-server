package ticketing.catalog.modules.venue.presentation.http.createvenue;

import java.util.UUID;

public record CreateVenueResponse(
    UUID venueId, String name, String address, String timezone, String status, long version) {}
