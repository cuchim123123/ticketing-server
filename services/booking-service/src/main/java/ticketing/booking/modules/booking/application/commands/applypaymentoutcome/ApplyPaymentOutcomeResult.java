package ticketing.booking.modules.booking.application.commands.applypaymentoutcome;

import java.time.Instant;
import java.util.UUID;

public record ApplyPaymentOutcomeResult(
    UUID bookingId,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    boolean duplicateDelivery,
    boolean honoredPriorWithdrawalIntent,
    Instant updatedAt) {}
