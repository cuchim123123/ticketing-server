package ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement;

import java.util.UUID;

public record BlockBookingEntitlementCommand(
    UUID bookingId,
    UUID performanceId,
    UUID customerId,
    String cancellationType,
    String reason,
    UUID operationId) {}
