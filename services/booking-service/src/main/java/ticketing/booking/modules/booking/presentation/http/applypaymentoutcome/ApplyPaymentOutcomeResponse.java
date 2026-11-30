package ticketing.booking.modules.booking.presentation.http.applypaymentoutcome;

import java.time.Instant;
import java.util.UUID;

public record ApplyPaymentOutcomeResponse(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    boolean duplicateDelivery,
    boolean honoredPriorWithdrawalIntent,
    Instant updatedAt) {}
