package ticketing.payment.modules.payment.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record ReleaseAuthorization(
    UUID id, UUID bookingId, UUID paymentSessionId, String reason, Instant authorizedAt) {
  public ReleaseAuthorization {
    Objects.requireNonNull(id, "id required");
    Objects.requireNonNull(bookingId, "bookingId required");
    Objects.requireNonNull(reason, "reason required");
    Objects.requireNonNull(authorizedAt, "authorizedAt required");
  }
}
