package ticketing.booking.modules.booking.application.models;

import java.time.Instant;
import java.util.UUID;

public record BookingOutboxSummary(
    UUID id,
    String eventType,
    String destinationType,
    String topicOrQueue,
    String partitionOrGroupKey,
    String payloadJson,
    Instant occurredAt) {}
