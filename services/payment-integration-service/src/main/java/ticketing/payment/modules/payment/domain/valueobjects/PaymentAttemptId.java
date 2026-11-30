package ticketing.payment.modules.payment.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record PaymentAttemptId(UUID value) {
  public PaymentAttemptId {
    Objects.requireNonNull(value, "paymentAttemptId required");
  }
}
