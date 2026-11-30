package ticketing.payment.modules.payment.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record PaymentSessionId(UUID value) {
  public PaymentSessionId {
    Objects.requireNonNull(value, "paymentSessionId required");
  }
}
