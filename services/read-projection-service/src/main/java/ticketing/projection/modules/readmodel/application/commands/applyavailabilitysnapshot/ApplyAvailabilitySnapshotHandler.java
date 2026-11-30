package ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.domain.valueobjects.LaneOfferStock;

public final class ApplyAvailabilitySnapshotHandler {
  private final ProjectionStorePort store;
  private final PublicSnapshotStorePort snapshotStore;
  private final OfferAvailabilityPolicy availabilityPolicy;
  private final Clock clock;

  public ApplyAvailabilitySnapshotHandler(
      ProjectionStorePort store,
      PublicSnapshotStorePort snapshotStore,
      OfferAvailabilityPolicy availabilityPolicy,
      Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.snapshotStore = Objects.requireNonNull(snapshotStore, "snapshotStore required");
    this.availabilityPolicy =
        Objects.requireNonNull(availabilityPolicy, "availabilityPolicy required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ApplyAvailabilitySnapshotResult handle(ApplyAvailabilitySnapshotCommand command) {
    Objects.requireNonNull(command, "command required");
    long gen = store.activeGeneration();
    if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
      return new ApplyAvailabilitySnapshotResult(
          command.performanceId(), command.offerId(), 0, false, false);
    }
    int available =
        availabilityPolicy.computeOfferAvailable(
            command.lanes().stream()
                .map(
                    l ->
                        new LaneOfferStock(
                            l.laneId(), l.availableSourceStock(), l.remainingOfferQuota()))
                .toList());
    Instant now = clock.instant();
    boolean applied =
        store.upsertOfferAvailability(
            gen,
            new OfferAvailabilityView(
                command.performanceId(),
                command.offerId(),
                command.categoryId(),
                command.inventorySourceType(),
                available,
                command.sourceVersion(),
                now));
    boolean published = false;
    if (applied) {
      published =
          snapshotStore.publishWithGenerationFence(
              "availability:" + command.performanceId() + ":" + command.offerId(),
              command.sourceVersion(),
              "{\"performanceId\":\""
                  + command.performanceId()
                  + "\",\"offerId\":\""
                  + command.offerId()
                  + "\",\"availableQuantity\":"
                  + available
                  + ",\"version\":"
                  + command.sourceVersion()
                  + "}",
              now);
    }
    return new ApplyAvailabilitySnapshotResult(
        command.performanceId(), command.offerId(), available, applied, published);
  }
}
