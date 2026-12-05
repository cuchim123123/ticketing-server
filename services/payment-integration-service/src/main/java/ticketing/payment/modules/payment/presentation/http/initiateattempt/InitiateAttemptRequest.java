package ticketing.payment.modules.payment.presentation.http.initiateattempt;

public record InitiateAttemptRequest(
    String preferredProviderCode,
    String idempotencyKey,
    String returnUrl,
    String paymentMethodId,
    boolean confirmImmediately) {}
