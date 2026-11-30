package ticketing.ticketing.modules.ticket.application.commands.redeemticket;

import java.util.UUID;

public record RedeemTicketCommand(String credentialJws, UUID performanceId, UUID gateOperatorId) {}
