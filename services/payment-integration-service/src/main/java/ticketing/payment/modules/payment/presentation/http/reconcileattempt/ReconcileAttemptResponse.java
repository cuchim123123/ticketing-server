package ticketing.payment.modules.payment.presentation.http.reconcileattempt;

import java.util.UUID;

public record ReconcileAttemptResponse(
    UUID paymentSessionId,
    UUID attemptId,
    String providerCode,
    String attemptStatus,
    String collectionStatus,
    boolean safeForUnpaidRelease,
    boolean quarantined) {}
