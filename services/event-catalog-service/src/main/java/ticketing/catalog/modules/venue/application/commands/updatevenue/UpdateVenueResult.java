package ticketing.catalog.modules.venue.application.commands.updatevenue;

import java.util.UUID;

public record UpdateVenueResult(
    UUID venueId, String name, String address, String timezone, String status, long version) {}
