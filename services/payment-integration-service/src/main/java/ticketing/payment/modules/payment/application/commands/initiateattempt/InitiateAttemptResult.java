package ticketing.payment.modules.payment.application.commands.initiateattempt;

import java.util.UUID;

public record InitiateAttemptResult(
    UUID paymentSessionId,
    UUID attemptId,
    String providerCode,
    String providerReference,
    String attemptStatus,
    String collectionStatus,
    boolean quarantined,
    String redirectUrl) {}
