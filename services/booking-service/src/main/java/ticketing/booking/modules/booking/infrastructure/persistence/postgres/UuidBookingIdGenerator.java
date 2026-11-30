package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;

public final class UuidBookingIdGenerator implements BookingIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
