package ticketing.payment.modules.payment.application.commands.requestrefund;

import java.time.Instant;
import java.util.UUID;

public record RequestRefundResult(
    UUID refundId,
    UUID bookingId,
    String providerCode,
    long amountMinorUnits,
    String currency,
    String status,
    String providerRefundReference,
    boolean idempotentReplay,
    Instant updatedAt) {}
