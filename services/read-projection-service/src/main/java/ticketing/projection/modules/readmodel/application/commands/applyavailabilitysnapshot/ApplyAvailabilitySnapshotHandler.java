package ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.domain.valueobjects.LaneOfferStock;

public final class ApplyAvailabilitySnapshotHandler {
  private static final int MAX_OUTBOX_ATTEMPTS = 50;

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

  private record TxOutcome(
      boolean duplicate, int available, boolean applied, ProjectionOutboxTask stagedTask) {}

  public ApplyAvailabilitySnapshotResult handle(ApplyAvailabilitySnapshotCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    int available =
        availabilityPolicy.computeOfferAvailable(
            command.lanes().stream()
                .map(
                    l ->
                        new LaneOfferStock(
                            l.laneId(), l.availableSourceStock(), l.remainingOfferQuota()))
                .toList());

    TxOutcome txOutcome =
        store.executeAtomically(
            () -> {
              long gen = store.activeGeneration();
              if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
                return new TxOutcome(true, 0, false, null);
              }
              OfferAvailabilityView availView =
                  new OfferAvailabilityView(
                      command.performanceId(),
                      command.offerId(),
                      command.categoryId(),
                      command.inventorySourceType(),
                      available,
                      command.sourceVersion(),
                      now);
              boolean applied = store.upsertOfferAvailability(gen, availView);
              store
                  .activeShadowGeneration()
                  .filter(shadowGen -> shadowGen != gen)
                  .ifPresent(shadowGen -> store.upsertOfferAvailability(shadowGen, availView));
              ProjectionOutboxTask task = null;
              if (applied) {
                String payload =
                    "{\"performanceId\":\""
                        + command.performanceId()
                        + "\",\"offerId\":\""
                        + command.offerId()
                        + "\",\"availableQuantity\":"
                        + available
                        + ",\"version\":"
                        + command.sourceVersion()
                        + "}";
                task =
                    ProjectionOutboxTask.publishSnapshot(
                        "pub-avail:"
                            + command.performanceId()
                            + ":"
                            + command.offerId()
                            + ":"
                            + command.sourceVersion(),
                        "availability:" + command.performanceId() + ":" + command.offerId(),
                        command.sourceVersion(),
                        payload,
                        now);
                store.enqueueOutboxTask(task);
              }
              return new TxOutcome(false, available, applied, task);
            });

    if (txOutcome.duplicate()) {
      return new ApplyAvailabilitySnapshotResult(
          command.performanceId(), command.offerId(), 0, false, false);
    }

    boolean published = false;
    if (txOutcome.stagedTask() != null) {
      ProjectionOutboxTask task = txOutcome.stagedTask();
      try {
        published =
            snapshotStore.publishWithGenerationFence(
                task.targetKey(), task.version(), task.payloadJson(), task.occurredAt());
        store.markOutboxTaskCompleted(task.taskId());
      } catch (RuntimeException ex) {
        store.recordOutboxTaskFailure(task.taskId(), ex.getMessage(), now, MAX_OUTBOX_ATTEMPTS);
      }
    }
    return new ApplyAvailabilitySnapshotResult(
        command.performanceId(),
        command.offerId(),
        txOutcome.available(),
        txOutcome.applied(),
        published);
  }
}
