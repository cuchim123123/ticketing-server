package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingOutboxSummary;
import ticketing.booking.modules.booking.application.models.OrganizerCancellationCursor;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;

public final class JpaBookingMessagingAdapter implements BookingMessagingPort {
  private static final String CANONICAL_BOOKING_TOPIC = "ticketing.booking.events.v1";

  private final SpringDataBookingInboxRepository inboxRepo;
  private final SpringDataBookingTimelineRepository timelineRepo;
  private final SpringDataBookingOutboxRepository outboxRepo;
  private final SpringDataBookingOutboxGroupCursorRepository sqsCursorRepo;
  private final SpringDataBookingKafkaOutboxRepository kafkaOutboxRepo;
  private final SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepo;
  private final SpringDataOrganizerCancellationCursorRepository cancellationCursorRepo;

  public JpaBookingMessagingAdapter(
      SpringDataBookingInboxRepository inboxRepo,
      SpringDataBookingTimelineRepository timelineRepo,
      SpringDataBookingOutboxRepository outboxRepo,
      SpringDataBookingOutboxGroupCursorRepository sqsCursorRepo,
      SpringDataBookingKafkaOutboxRepository kafkaOutboxRepo,
      SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepo,
      SpringDataOrganizerCancellationCursorRepository cancellationCursorRepo) {
    this.inboxRepo = Objects.requireNonNull(inboxRepo, "inboxRepo required");
    this.timelineRepo = Objects.requireNonNull(timelineRepo, "timelineRepo required");
    this.outboxRepo = Objects.requireNonNull(outboxRepo, "outboxRepo required");
    this.sqsCursorRepo = Objects.requireNonNull(sqsCursorRepo, "sqsCursorRepo required");
    this.kafkaOutboxRepo = Objects.requireNonNull(kafkaOutboxRepo, "kafkaOutboxRepo required");
    this.kafkaCursorRepo = Objects.requireNonNull(kafkaCursorRepo, "kafkaCursorRepo required");
    this.cancellationCursorRepo =
        Objects.requireNonNull(cancellationCursorRepo, "cancellationCursorRepo required");
  }

  @Override
  public boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    return inboxRepo.insertIgnore(messageId, producer, operationId, messageType, now) > 0;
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
    if ("KAFKA".equalsIgnoreCase(destinationType)) {
      long seq = kafkaCursorRepo.allocateNextSequence(partitionOrGroupKey, now);
      String topic =
          (topicOrQueue == null || topicOrQueue.isBlank() || "booking.events".equals(topicOrQueue))
              ? CANONICAL_BOOKING_TOPIC
              : topicOrQueue;
      String enrichedPayload = enrichKafkaPayloadWithEventType(payloadJson, eventType, id);
      kafkaOutboxRepo.saveAndFlush(
          new BookingKafkaOutboxJpaEntity(
              id,
              aggregateType,
              aggregateId,
              aggregateVersion,
              eventType,
              topic,
              partitionOrGroupKey,
              seq,
              operationId,
              correlationId,
              enrichedPayload,
              now));
      return;
    }
    long seq = sqsCursorRepo.allocateNextSequence(partitionOrGroupKey, now);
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
            seq,
            operationId,
            correlationId,
            payloadJson,
            now));
  }

  @Override
  public List<BookingOutboxSummary> listOutboxEventsForBooking(UUID bookingId) {
    List<BookingOutboxSummary> merged = new ArrayList<>();
    for (BookingOutboxJpaEntity row :
        outboxRepo.findByAggregateIdOrderByOccurredAtAscSequenceNoAsc(bookingId)) {
      merged.add(
          new BookingOutboxSummary(
              row.getId(),
              row.getEventType(),
              row.getDestinationType(),
              row.getTopicOrQueue(),
              row.getPartitionOrGroupKey(),
              row.getPayloadJson(),
              row.getOccurredAt()));
    }
    for (BookingKafkaOutboxJpaEntity row :
        kafkaOutboxRepo.findByAggregateIdOrderByOccurredAtAscGroupSequenceAsc(bookingId)) {
      merged.add(
          new BookingOutboxSummary(
              row.getId(),
              row.getEventType(),
              "KAFKA",
              row.getTopic(),
              row.getPartitionKey(),
              row.getPayloadJson(),
              row.getOccurredAt()));
    }
    merged.sort(Comparator.comparing(BookingOutboxSummary::occurredAt));
    return List.copyOf(merged);
  }

  @Override
  public Optional<OrganizerCancellationCursor> findOrganizerCancellationCursorForUpdate(
      UUID performanceId) {
    return cancellationCursorRepo
        .findByPerformanceIdForUpdate(performanceId)
        .map(
            row ->
                new OrganizerCancellationCursor(
                    row.getPerformanceId(),
                    row.getOperationId(),
                    row.getLastBookingId(),
                    row.isCompleted(),
                    row.getUpdatedAt()));
  }

  @Override
  public void saveOrganizerCancellationCursor(
      UUID performanceId, UUID operationId, UUID lastBookingId, boolean completed, Instant now) {
    Optional<OrganizerCancellationCursorJpaEntity> existing =
        cancellationCursorRepo.findByPerformanceIdForUpdate(performanceId);
    if (existing.isPresent()) {
      existing.get().advance(operationId, lastBookingId, completed, now);
      cancellationCursorRepo.saveAndFlush(existing.get());
    } else {
      cancellationCursorRepo.saveAndFlush(
          new OrganizerCancellationCursorJpaEntity(
              performanceId, operationId, lastBookingId, completed, now));
    }
  }

  private static String enrichKafkaPayloadWithEventType(
      String payloadJson, String eventType, UUID eventId) {
    if (payloadJson == null || payloadJson.isBlank()) {
      return "{\"outboxEventId\":\"" + eventId + "\",\"eventType\":\"" + eventType + "\"}";
    }
    String trimmed = payloadJson.trim();
    if (!trimmed.startsWith("{") || trimmed.length() < 2) {
      return payloadJson;
    }
    boolean hasEventType = trimmed.contains("\"eventType\"");
    boolean hasOutboxEventId = trimmed.contains("\"outboxEventId\"");
    if (hasEventType && hasOutboxEventId) {
      return payloadJson;
    }
    StringBuilder prefix = new StringBuilder("{");
    if (!hasEventType && eventType != null && !eventType.isBlank()) {
      prefix.append("\"eventType\":\"").append(eventType).append('"');
    }
    if (!hasOutboxEventId && eventId != null) {
      if (prefix.length() > 1) {
        prefix.append(',');
      }
      prefix.append("\"outboxEventId\":\"").append(eventId).append('"');
    }
    if (trimmed.equals("{}")) {
      return prefix.append('}').toString();
    }
    if (prefix.length() > 1) {
      prefix.append(',');
    }
    return prefix.append(trimmed.substring(1)).toString();
  }
}
