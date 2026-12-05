package ticketing.payment.modules.payment.presentation.http.initiateattempt;

import java.util.UUID;

public record InitiateAttemptResponse(
    UUID paymentSessionId,
    UUID attemptId,
    String providerCode,
    String providerReference,
    String attemptStatus,
    String collectionStatus,
    boolean quarantined,
    String redirectUrl,
    String clientSecret) {}
