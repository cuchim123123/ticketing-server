package ticketing.ticketing.modules.ticket.infrastructure.crypto;

import java.util.UUID;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;

public final class UuidTicketingIdGenerator implements TicketingIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
