package ticketing.payment.modules.payment.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;

public record PaymentClosureTombstone(UUID bookingId, String closedReason, Instant closedAt) {
  public PaymentClosureTombstone {
    Objects.requireNonNull(bookingId, "bookingId required");
    if (closedReason == null || closedReason.isBlank()) {
      throw new PaymentDomainException("closedReason is required");
    }
    Objects.requireNonNull(closedAt, "closedAt required");
  }
}
