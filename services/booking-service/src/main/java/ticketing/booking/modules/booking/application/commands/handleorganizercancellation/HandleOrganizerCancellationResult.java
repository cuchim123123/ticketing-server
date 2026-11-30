package ticketing.booking.modules.booking.application.commands.handleorganizercancellation;

import java.util.UUID;

public record HandleOrganizerCancellationResult(
    UUID performanceId,
    int affectedBookings,
    int refundFlowsTriggered,
    int unpaidClosuresTriggered,
    boolean duplicateDelivery) {}
