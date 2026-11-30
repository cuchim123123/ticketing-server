package ticketing.payment.modules.payment.presentation.http.preparesession;

import java.time.Instant;
import java.util.UUID;

public record PrepareSessionResponse(
    UUID paymentSessionId,
    UUID bookingId,
    String initiationGateStatus,
    String collectionStatus,
    boolean alreadyExisted,
    Instant createdAt) {}
