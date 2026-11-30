package ticketing.payment.modules.payment.application.commands.closeinitiationgate;

import java.time.Instant;
import java.util.UUID;

public record CloseInitiationGateResult(
    UUID bookingId,
    boolean sessionExisted,
    boolean safeForUnpaidRelease,
    String closedReason,
    Instant closedAt) {}
