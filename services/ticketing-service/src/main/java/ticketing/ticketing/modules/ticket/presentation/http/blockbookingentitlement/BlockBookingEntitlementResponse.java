package ticketing.ticketing.modules.ticket.presentation.http.blockbookingentitlement;

import java.time.Instant;
import java.util.UUID;

public record BlockBookingEntitlementResponse(
    UUID bookingId,
    String entitlementStatus,
    boolean preIssuanceTombstone,
    int blockedTicketCount,
    Instant updatedAt) {}
