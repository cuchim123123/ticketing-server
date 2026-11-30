package ticketing.booking.modules.booking.application.commands.materializebooking;

import java.time.Instant;
import java.util.UUID;

public record MaterializeBookingCommand(
    UUID messageId,
    UUID operationId,
    UUID reservationId,
    UUID customerId,
    UUID eventId,
    UUID performanceId,
    UUID campaignId,
    UUID offerId,
    UUID categoryId,
    int quantity,
    long unitPriceMinor,
    String currency,
    Instant checkoutDeadline,
    boolean cancellationEnabled,
    Instant cancellationDeadline,
    Instant checkInClosesAt) {}
