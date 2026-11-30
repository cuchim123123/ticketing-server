package ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement;

import java.time.Instant;
import java.util.UUID;

public record BlockBookingEntitlementResult(
    UUID bookingId,
    String entitlementStatus,
    boolean preIssuanceTombstone,
    int blockedTicketCount,
    Instant updatedAt) {}
