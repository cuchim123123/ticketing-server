package ticketing.payment.modules.payment.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record RefundOperationId(UUID value) {
  public RefundOperationId {
    Objects.requireNonNull(value, "refundOperationId required");
  }
}
