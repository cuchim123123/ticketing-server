package ticketing.payment.modules.payment.application.commands.requestrefund;

import java.util.UUID;

public record RequestRefundCommand(
    UUID bookingId, long amountMinorUnits, String currency, String idempotencyKey, String reason) {}
