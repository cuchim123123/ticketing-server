package ticketing.ticketing.modules.ticket.application.queries.getticketcredential;

import java.util.UUID;

public record GetTicketCredentialQuery(UUID ticketId, UUID requesterId) {}
