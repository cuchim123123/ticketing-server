package ticketing.booking.modules.booking.application.commands.handleentitlementresult;

import java.time.Instant;
import java.util.UUID;

public record HandleEntitlementResultResult(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    boolean duplicateDelivery,
    Instant updatedAt) {}
