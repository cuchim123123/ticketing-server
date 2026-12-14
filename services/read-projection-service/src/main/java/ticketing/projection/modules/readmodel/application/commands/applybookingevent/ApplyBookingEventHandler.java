package ticketing.projection.modules.readmodel.application.commands.applybookingevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;

public final class ApplyBookingEventHandler {
  private static final int MAX_OUTBOX_ATTEMPTS = 50;

  private final ProjectionStorePort store;
  private final RealtimeBrokerPort broker;
  private final Clock clock;

  public ApplyBookingEventHandler(
      ProjectionStorePort store, RealtimeBrokerPort broker, Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.broker = Objects.requireNonNull(broker, "broker required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  private record TxOutcome(
      boolean duplicate, BookingStreamEvent streamEvent, ProjectionOutboxTask stagedTask) {}

  public ApplyBookingEventResult handle(ApplyBookingEventCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    TxOutcome txOutcome =
        store.executeAtomically(
            () -> {
              if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
                return new TxOutcome(true, null, null);
              }
              long gen = store.activeGeneration();
              BookingStreamEvent streamEvent =
                  store.recordBookingUpdate(
                      gen,
                      command.bookingId(),
                      command.customerId(),
                      command.bookingStatus(),
                      command.paymentStatus(),
                      command.fulfillmentStatus(),
                      command.sourceVersion(),
                      command.eventType(),
                      command.payloadJson() == null ? "{}" : command.payloadJson(),
                      now);
              store
                  .activeShadowGeneration()
                  .filter(shadowGen -> shadowGen != gen)
                  .ifPresent(
                      shadowGen ->
                          store.mirrorBookingProjection(
                              shadowGen,
                              command.bookingId(),
                              command.customerId(),
                              command.bookingStatus(),
                              command.paymentStatus(),
                              command.fulfillmentStatus(),
                              streamEvent.sequence(),
                              command.sourceVersion(),
                              now));
              ProjectionOutboxTask task =
                  ProjectionOutboxTask.publishBookingEvent(
                      "pub-bk:" + command.bookingId() + ":" + streamEvent.sequence(), streamEvent);
              store.enqueueOutboxTask(task);
              return new TxOutcome(false, streamEvent, task);
            });

    if (txOutcome.duplicate()) {
      return new ApplyBookingEventResult(command.bookingId(), 0L, true);
    }

    try {
      broker.publish(txOutcome.streamEvent());
      store.markOutboxTaskCompleted(txOutcome.stagedTask().taskId());
    } catch (RuntimeException ex) {
      store.recordOutboxTaskFailure(
          txOutcome.stagedTask().taskId(), ex.getMessage(), now, MAX_OUTBOX_ATTEMPTS);
    }
    return new ApplyBookingEventResult(
        command.bookingId(), txOutcome.streamEvent().sequence(), false);
  }
}
