package ticketing.payment.modules.payment.presentation.http.closeinitiationgate;

import java.time.Instant;
import java.util.UUID;

public record CloseInitiationGateResponse(
    UUID bookingId,
    boolean sessionExisted,
    boolean safeForUnpaidRelease,
    String closedReason,
    Instant closedAt) {}
