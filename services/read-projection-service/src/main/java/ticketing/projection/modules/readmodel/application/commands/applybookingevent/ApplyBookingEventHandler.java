package ticketing.projection.modules.readmodel.application.commands.applybookingevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;

public final class ApplyBookingEventHandler {
  private final ProjectionStorePort store;
  private final RealtimeBrokerPort broker;
  private final Clock clock;

  public ApplyBookingEventHandler(
      ProjectionStorePort store, RealtimeBrokerPort broker, Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.broker = Objects.requireNonNull(broker, "broker required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ApplyBookingEventResult handle(ApplyBookingEventCommand command) {
    Objects.requireNonNull(command, "command required");
    if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
      return new ApplyBookingEventResult(command.bookingId(), 0L, true);
    }
    Instant now = clock.instant();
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
    broker.publish(streamEvent);
    return new ApplyBookingEventResult(command.bookingId(), streamEvent.sequence(), false);
  }
}
