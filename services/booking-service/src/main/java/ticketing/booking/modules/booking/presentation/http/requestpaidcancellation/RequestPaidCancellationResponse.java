package ticketing.booking.modules.booking.presentation.http.requestpaidcancellation;

import java.time.Instant;
import java.util.UUID;

public record RequestPaidCancellationResponse(
    UUID bookingId, String bookingStatus, Instant updatedAt) {}
