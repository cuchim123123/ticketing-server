package ticketing.ticketing.modules.ticket.application.commands.redeemticket;

import java.time.Instant;
import java.util.UUID;

public record RedeemTicketResult(
    boolean admitted,
    String outcomeCode,
    UUID ticketId,
    UUID bookingId,
    UUID performanceId,
    Instant evaluatedAt) {}
