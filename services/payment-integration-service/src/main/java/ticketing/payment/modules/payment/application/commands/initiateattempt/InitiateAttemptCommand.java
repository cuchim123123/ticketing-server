package ticketing.payment.modules.payment.application.commands.initiateattempt;

import java.util.UUID;

public record InitiateAttemptCommand(
    UUID bookingId,
    String preferredProviderCode,
    String idempotencyKey,
    String returnUrl,
    boolean confirmImmediately) {}
