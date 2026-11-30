package ticketing.booking.modules.booking.application.commands.handlerefundsettled;

import java.util.UUID;

public record HandleRefundSettledCommand(
    UUID bookingId, UUID messageId, UUID operationId, String providerRefundReference) {}
