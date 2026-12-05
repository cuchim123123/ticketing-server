package ticketing.payment.modules.payment.application.commands.preparesession;

import java.time.Instant;
import java.util.UUID;

public record PrepareSessionCommand(
    UUID bookingId,
    UUID performanceId,
    UUID customerId,
    long amountMinorUnits,
    String currency,
    Instant checkoutDeadline) {
  public PrepareSessionCommand(
      UUID bookingId, UUID performanceId, UUID customerId, long amountMinorUnits, String currency) {
    this(bookingId, performanceId, customerId, amountMinorUnits, currency, null);
  }
}
