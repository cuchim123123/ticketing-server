package ticketing.payment.modules.payment.presentation.http.requestrefund;

import java.time.Instant;
import java.util.UUID;

public record RequestRefundResponse(
    UUID refundId,
    UUID bookingId,
    String providerCode,
    long amountMinorUnits,
    String currency,
    String status,
    String providerRefundReference,
    boolean idempotentReplay,
    Instant updatedAt) {}
