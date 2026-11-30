package ticketing.booking.modules.booking.application.commands.startcheckout;

import java.time.Instant;
import java.util.UUID;

public record StartCheckoutResult(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    UUID paymentSessionId,
    Instant checkoutDeadline,
    long totalAmountMinor,
    String currency) {}
