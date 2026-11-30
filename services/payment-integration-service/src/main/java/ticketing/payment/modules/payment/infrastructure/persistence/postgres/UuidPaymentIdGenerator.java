package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;

public final class UuidPaymentIdGenerator implements PaymentIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
