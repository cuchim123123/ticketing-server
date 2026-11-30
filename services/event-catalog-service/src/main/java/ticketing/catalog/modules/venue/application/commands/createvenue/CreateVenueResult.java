package ticketing.catalog.modules.venue.application.commands.createvenue;

import java.util.UUID;

public record CreateVenueResult(
    UUID venueId, String name, String address, String timezone, String status, long version) {}
