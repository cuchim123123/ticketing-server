package ticketing.ticketing.modules.ticket.application.commands.issuetickets;

import java.util.UUID;

public record IssueTicketsCommand(
    UUID bookingId,
    UUID performanceId,
    UUID categoryId,
    UUID customerId,
    int quantity,
    UUID messageId,
    UUID operationId) {}
