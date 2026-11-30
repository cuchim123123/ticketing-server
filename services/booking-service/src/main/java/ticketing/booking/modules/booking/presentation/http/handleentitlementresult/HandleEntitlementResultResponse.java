package ticketing.booking.modules.booking.presentation.http.handleentitlementresult;

import java.time.Instant;
import java.util.UUID;

public record HandleEntitlementResultResponse(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    boolean duplicateDelivery,
    Instant updatedAt) {}
