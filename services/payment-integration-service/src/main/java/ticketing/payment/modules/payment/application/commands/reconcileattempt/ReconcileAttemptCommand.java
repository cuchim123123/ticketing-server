package ticketing.payment.modules.payment.application.commands.reconcileattempt;

import java.util.UUID;

public record ReconcileAttemptCommand(UUID bookingId, UUID attemptId, boolean attemptCancel) {}
