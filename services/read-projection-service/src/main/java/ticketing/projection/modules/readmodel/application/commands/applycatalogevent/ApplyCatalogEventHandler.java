package ticketing.projection.modules.readmodel.application.commands.applycatalogevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

public final class ApplyCatalogEventHandler {
  private final ProjectionStorePort store;
  private final Clock clock;

  public ApplyCatalogEventHandler(ProjectionStorePort store, Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ApplyCatalogEventResult handle(ApplyCatalogEventCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    return store.executeAtomically(
        () -> {
          long gen = store.activeGeneration();
          if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
            return new ApplyCatalogEventResult(command.sourceEventId(), false, true, gen);
          }
          EventListingView listing =
              new EventListingView(
                  command.sourceEventId(),
                  command.slug(),
                  command.title(),
                  command.status(),
                  command.sourceVersion(),
                  now);
          boolean applied = store.upsertEventListing(gen, listing);
          store
              .activeShadowGeneration()
              .filter(shadowGen -> shadowGen != gen)
              .ifPresent(shadowGen -> store.upsertEventListing(shadowGen, listing));
          return new ApplyCatalogEventResult(command.sourceEventId(), applied, false, gen);
        });
  }
}
