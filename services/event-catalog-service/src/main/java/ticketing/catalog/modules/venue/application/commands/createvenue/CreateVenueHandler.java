package ticketing.catalog.modules.venue.application.commands.createvenue;

import java.time.Clock;
import java.util.Objects;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueIdGenerator;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueRepository;
import ticketing.catalog.modules.venue.domain.aggregates.Venue;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueId;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueTimezone;

public final class CreateVenueHandler {
  private final VenueRepository venues;
  private final VenueIdGenerator idGenerator;
  private final Clock clock;

  public CreateVenueHandler(VenueRepository venues, VenueIdGenerator idGenerator, Clock clock) {
    this.venues = Objects.requireNonNull(venues, "venues must not be null");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public CreateVenueResult handle(CreateVenueCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    Venue venue =
        Venue.create(
            new VenueId(idGenerator.nextId()),
            command.name(),
            command.address(),
            new VenueTimezone(command.timezone()),
            clock.instant());
    Venue saved = venues.save(venue);
    return new CreateVenueResult(
        saved.id().value(),
        saved.name(),
        saved.address(),
        saved.timezone().value(),
        saved.status().name(),
        saved.version());
  }
}
