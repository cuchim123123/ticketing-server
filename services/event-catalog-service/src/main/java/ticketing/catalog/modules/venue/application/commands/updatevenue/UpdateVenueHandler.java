package ticketing.catalog.modules.venue.application.commands.updatevenue;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.catalog.modules.venue.application.exceptions.VenueNotFoundException;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueRepository;
import ticketing.catalog.modules.venue.domain.aggregates.Venue;
import ticketing.catalog.modules.venue.domain.exceptions.VenueDomainException;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueId;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueStatus;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueTimezone;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class UpdateVenueHandler {
  private final VenueRepository venues;
  private final TransactionRunner transactions;
  private final Clock clock;

  public UpdateVenueHandler(VenueRepository venues, TransactionRunner transactions, Clock clock) {
    this.venues = Objects.requireNonNull(venues, "venues must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public UpdateVenueResult handle(UpdateVenueCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    VenueTimezone tz = command.timezone() == null ? null : new VenueTimezone(command.timezone());
    VenueStatus status = command.status() == null ? null : parseStatus(command.status());
    return transactions.execute(
        () -> {
          Venue venue =
              venues
                  .findById(new VenueId(command.venueId()))
                  .orElseThrow(() -> new VenueNotFoundException(command.venueId()));
          venue.update(command.name(), command.address(), tz, status, clock.instant());
          Venue saved = venues.save(venue);
          return new UpdateVenueResult(
              saved.id().value(),
              saved.name(),
              saved.address(),
              saved.timezone().value(),
              saved.status().name(),
              saved.version());
        });
  }

  private static VenueStatus parseStatus(String raw) {
    try {
      return VenueStatus.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new VenueDomainException("Unknown venue status: " + raw);
    }
  }
}
