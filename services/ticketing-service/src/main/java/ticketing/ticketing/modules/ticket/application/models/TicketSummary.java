package ticketing.ticketing.modules.ticket.application.models;

import java.time.Instant;
import java.util.UUID;

public record TicketSummary(
    UUID ticketId,
    UUID bookingId,
    UUID performanceId,
    UUID categoryId,
    UUID customerId,
    int lineIndex,
    int ordinal,
    String status,
    int credentialVersion,
    Instant issuedAt) {}
