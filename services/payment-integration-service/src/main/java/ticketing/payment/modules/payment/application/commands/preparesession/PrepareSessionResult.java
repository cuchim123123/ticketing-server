package ticketing.payment.modules.payment.application.commands.preparesession;

import java.time.Instant;
import java.util.UUID;

public record PrepareSessionResult(
    UUID paymentSessionId,
    UUID bookingId,
    String initiationGateStatus,
    String collectionStatus,
    boolean alreadyExisted,
    Instant createdAt) {}
