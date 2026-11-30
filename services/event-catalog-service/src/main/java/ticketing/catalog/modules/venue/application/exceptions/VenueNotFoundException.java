package ticketing.catalog.modules.venue.application.exceptions;

import java.util.UUID;

public final class VenueNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public VenueNotFoundException(UUID venueId) {
    super("Venue not found: " + venueId);
  }
}
