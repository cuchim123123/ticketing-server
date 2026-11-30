package ticketing.booking.modules.booking.application.ports.outbound;

import java.util.UUID;

public interface BookingIdGenerator {
  UUID nextId();
}
