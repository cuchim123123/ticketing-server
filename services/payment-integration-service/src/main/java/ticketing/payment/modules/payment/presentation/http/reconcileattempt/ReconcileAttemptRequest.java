package ticketing.payment.modules.payment.presentation.http.reconcileattempt;

import java.util.UUID;

public record ReconcileAttemptRequest(UUID attemptId, boolean attemptCancel) {}
