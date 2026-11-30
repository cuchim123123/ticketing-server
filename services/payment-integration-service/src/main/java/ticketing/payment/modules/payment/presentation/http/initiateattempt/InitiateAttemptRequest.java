package ticketing.payment.modules.payment.presentation.http.initiateattempt;

public record InitiateAttemptRequest(
    String preferredProviderCode,
    String idempotencyKey,
    String returnUrl,
    boolean confirmImmediately) {}
