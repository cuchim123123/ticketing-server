package ticketing.booking.modules.booking.presentation.http.handleorganizercancellation;

import java.util.UUID;

public record HandleOrganizerCancellationResponse(
    UUID performanceId,
    int affectedBookings,
    int refundFlowsTriggered,
    int unpaidClosuresTriggered,
    boolean duplicateDelivery) {}
