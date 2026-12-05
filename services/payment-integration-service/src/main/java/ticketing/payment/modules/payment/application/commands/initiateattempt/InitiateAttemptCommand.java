package ticketing.payment.modules.payment.application.commands.initiateattempt;

import java.util.UUID;

public record InitiateAttemptCommand(
    UUID bookingId,
    UUID requesterId,
    boolean privileged,
    String preferredProviderCode,
    String idempotencyKey,
    String returnUrl,
    String paymentMethodId,
    boolean confirmImmediately) {}
