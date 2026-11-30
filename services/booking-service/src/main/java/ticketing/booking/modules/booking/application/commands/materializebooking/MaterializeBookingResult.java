package ticketing.booking.modules.booking.application.commands.materializebooking;

import java.time.Instant;
import java.util.UUID;

public record MaterializeBookingResult(
    UUID bookingId,
    UUID reservationId,
    String bookingStatus,
    String paymentStatus,
    long totalAmountMinor,
    String currency,
    boolean duplicateDelivery,
    Instant createdAt) {}
