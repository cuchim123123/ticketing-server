package ticketing.booking.modules.booking.application.models;

import java.time.Instant;
import java.util.UUID;

public record BookingTimelineView(UUID id, String eventType, String detail, Instant occurredAt) {}
