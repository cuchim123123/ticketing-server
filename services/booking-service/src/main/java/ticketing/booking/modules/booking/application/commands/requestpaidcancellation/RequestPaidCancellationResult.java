package ticketing.booking.modules.booking.application.commands.requestpaidcancellation;

import java.time.Instant;
import java.util.UUID;

public record RequestPaidCancellationResult(
    UUID bookingId, String bookingStatus, Instant updatedAt) {}
