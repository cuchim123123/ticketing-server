package ticketing.booking.modules.booking.application.models;

import java.time.Instant;
import java.util.UUID;

public record BookingSummary(
    UUID bookingId,
    UUID reservationId,
    UUID customerId,
    UUID eventId,
    UUID performanceId,
    UUID campaignId,
    UUID offerId,
    UUID categoryId,
    int quantity,
    long unitPriceMinor,
    long totalAmountMinor,
    String currency,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    Instant checkoutDeadline,
    boolean cancellationEnabled,
    Instant cancellationDeadline,
    Instant checkInClosesAt,
    UUID paymentSessionId,
    UUID releaseAuthorizationId,
    Instant availableVerifiedAt,
    Instant createdAt,
    Instant updatedAt) {}
