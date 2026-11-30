package ticketing.payment.modules.payment.application.commands.preparesession;

import java.util.UUID;

public record PrepareSessionCommand(
    UUID bookingId, UUID performanceId, UUID customerId, long amountMinorUnits, String currency) {}
