package ticketing.ticketing.modules.ticket.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.models.TicketCredentialView;
import ticketing.ticketing.modules.ticket.application.models.TicketSummary;

public interface TicketReadPort {
  Optional<TicketCredentialView> findCredentialByTicketId(UUID ticketId);

  List<TicketSummary> listByCustomer(UUID customerId);
}
