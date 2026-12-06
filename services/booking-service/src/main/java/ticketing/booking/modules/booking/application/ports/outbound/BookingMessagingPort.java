package ticketing.booking.modules.booking.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingOutboxSummary;
import ticketing.booking.modules.booking.application.models.OrganizerCancellationCursor;

public interface BookingMessagingPort {
  boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now);

  void appendTimeline(UUID eventId, UUID bookingId, String eventType, String detail, Instant now);

  void enqueueOutbox(
      UUID id,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String destinationType,
      String topicOrQueue,
      String partitionOrGroupKey,
      UUID operationId,
      UUID correlationId,
      String payloadJson,
      Instant now);

  List<BookingOutboxSummary> listOutboxEventsForBooking(UUID bookingId);

  default Optional<OrganizerCancellationCursor> findOrganizerCancellationCursorForUpdate(
      UUID performanceId) {
    return Optional.empty();
  }

  default void saveOrganizerCancellationCursor(
      UUID performanceId, UUID operationId, UUID lastBookingId, boolean completed, Instant now) {}
}
