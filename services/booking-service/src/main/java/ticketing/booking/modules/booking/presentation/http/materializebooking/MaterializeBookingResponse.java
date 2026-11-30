package ticketing.booking.modules.booking.presentation.http.materializebooking;

import java.time.Instant;
import java.util.UUID;

public record MaterializeBookingResponse(
    UUID bookingId,
    UUID reservationId,
    String bookingStatus,
    String paymentStatus,
    long totalAmountMinor,
    String currency,
    boolean duplicateDelivery,
    Instant createdAt) {}
