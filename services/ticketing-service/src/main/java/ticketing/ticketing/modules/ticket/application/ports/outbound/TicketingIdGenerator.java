package ticketing.ticketing.modules.ticket.application.ports.outbound;

import java.util.UUID;

public interface TicketingIdGenerator {
  UUID nextId();
}
