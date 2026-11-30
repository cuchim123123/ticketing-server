package ticketing.booking.modules.booking.application.commands.applypaymentoutcome;

import java.util.UUID;

public record ApplyPaymentOutcomeCommand(
    UUID bookingId,
    UUID messageId,
    UUID operationId,
    String outcomeType,
    UUID releaseAuthorizationId,
    String detail) {}
