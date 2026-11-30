package ticketing.projection.modules.readmodel.application.models;

import java.time.Instant;
import java.util.UUID;

public record BookingStreamEvent(
    long sequence, UUID bookingId, String eventType, String payloadJson, Instant occurredAt) {}
