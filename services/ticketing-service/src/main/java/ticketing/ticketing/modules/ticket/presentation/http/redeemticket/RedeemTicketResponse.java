package ticketing.ticketing.modules.ticket.presentation.http.redeemticket;

import java.time.Instant;
import java.util.UUID;

public record RedeemTicketResponse(
    boolean admitted,
    String outcomeCode,
    UUID ticketId,
    UUID bookingId,
    UUID performanceId,
    Instant evaluatedAt) {}
