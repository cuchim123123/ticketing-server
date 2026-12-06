package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingOutboxSummary;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;

public final class JpaBookingMessagingAdapter implements BookingMessagingPort {
  private final SpringDataBookingInboxRepository inboxRepo;
  private final SpringDataBookingTimelineRepository timelineRepo;
  private final SpringDataBookingOutboxRepository outboxRepo;

  public JpaBookingMessagingAdapter(
      SpringDataBookingInboxRepository inboxRepo,
      SpringDataBookingTimelineRepository timelineRepo,
      SpringDataBookingOutboxRepository outboxRepo) {
    this.inboxRepo = Objects.requireNonNull(inboxRepo, "inboxRepo required");
    this.timelineRepo = Objects.requireNonNull(timelineRepo, "timelineRepo required");
    this.outboxRepo = Objects.requireNonNull(outboxRepo, "outboxRepo required");
  }

  @Override
  public boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    if (inboxRepo.existsById(messageId)) {
      return false;
    }
    inboxRepo.saveAndFlush(
        new BookingInboxJpaEntity(messageId, producer, operationId, messageType, now));
    return true;
  }

  @Override
  public void appendTimeline(
      UUID eventId, UUID bookingId, String eventType, String detail, Instant now) {
    timelineRepo.saveAndFlush(
        new BookingTimelineJpaEntity(eventId, bookingId, eventType, detail, now));
  }

  @Override
  public void enqueueOutbox(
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
      Instant now) {
    outboxRepo.saveAndFlush(
        new BookingOutboxJpaEntity(
            id,
            aggregateType,
            aggregateId,
            aggregateVersion,
            eventType,
            destinationType,
            topicOrQueue,
            partitionOrGroupKey,
            operationId,
            correlationId,
            payloadJson,
            now));
  }

  @Override
  public List<BookingOutboxSummary> listOutboxEventsForBooking(UUID bookingId) {
    return outboxRepo.findByAggregateIdOrderByOccurredAtAscSequenceNoAsc(bookingId).stream()
        .map(
            row ->
                new BookingOutboxSummary(
                    row.getId(),
                    row.getEventType(),
                    row.getDestinationType(),
                    row.getTopicOrQueue(),
                    row.getPartitionOrGroupKey(),
                    row.getPayloadJson(),
                    row.getOccurredAt()))
        .toList();
  }
}
