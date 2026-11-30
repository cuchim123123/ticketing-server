package ticketing.booking.modules.booking.presentation.http.handlerefundsettled;

import java.time.Instant;
import java.util.UUID;

public record HandleRefundSettledResponse(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    boolean duplicateDelivery,
    Instant updatedAt) {}
