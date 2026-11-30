package ticketing.payment.modules.payment.application.ports.outbound;

import java.util.UUID;

public interface PaymentIdGenerator {
  UUID nextId();
}
