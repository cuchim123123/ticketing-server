package ticketing.catalog.modules.venue.application.models;

import java.util.UUID;

public record VenueSummary(
    UUID venueId, String name, String address, String timezone, String status, long version) {}
