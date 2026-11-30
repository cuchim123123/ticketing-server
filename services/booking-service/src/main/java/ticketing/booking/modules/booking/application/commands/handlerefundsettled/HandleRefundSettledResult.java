package ticketing.booking.modules.booking.application.commands.handlerefundsettled;

import java.time.Instant;
import java.util.UUID;

public record HandleRefundSettledResult(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    boolean duplicateDelivery,
    Instant updatedAt) {}
