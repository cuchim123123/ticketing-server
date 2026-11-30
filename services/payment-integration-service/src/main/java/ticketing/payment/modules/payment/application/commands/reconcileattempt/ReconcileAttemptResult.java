package ticketing.payment.modules.payment.application.commands.reconcileattempt;

import java.util.UUID;

public record ReconcileAttemptResult(
    UUID paymentSessionId,
    UUID attemptId,
    String providerCode,
    String attemptStatus,
    String collectionStatus,
    boolean safeForUnpaidRelease,
    boolean quarantined) {}
