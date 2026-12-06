package ticketing.booking.modules.booking.application.models;

import java.time.Instant;
import java.util.UUID;

public record OrganizerCancellationCursor(
    UUID performanceId,
    UUID operationId,
    UUID lastBookingId,
    boolean completed,
    Instant updatedAt) {}
