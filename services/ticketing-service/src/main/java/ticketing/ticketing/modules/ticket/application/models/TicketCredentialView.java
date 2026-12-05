package ticketing.ticketing.modules.ticket.application.models;

import java.time.Instant;
import java.util.UUID;

public record TicketCredentialView(
    UUID ticketId,
    UUID bookingId,
    UUID performanceId,
    UUID categoryId,
    UUID customerId,
    String status,
    String entitlementStatus,
    String availabilityStatus,
    String gateStatus,
    Instant checkInClosesAt,
    int credentialVersion,
    String credentialKeyId,
    String credentialJws,
    Instant issuedAt) {}
