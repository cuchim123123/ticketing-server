package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "release_authorizations")
public class ReleaseAuthorizationJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "booking_id", nullable = false, unique = true)
  private UUID bookingId;

  @Column(name = "payment_session_id")
  private UUID paymentSessionId;

  @Column(name = "reason", nullable = false, length = 160)
  private String reason;

  @Column(name = "authorized_at", nullable = false)
  private Instant authorizedAt;

  protected ReleaseAuthorizationJpaEntity() {}

  public ReleaseAuthorizationJpaEntity(
      UUID id, UUID bookingId, UUID paymentSessionId, String reason, Instant authorizedAt) {
    this.id = id;
    this.bookingId = bookingId;
    this.paymentSessionId = paymentSessionId;
    this.reason = reason;
    this.authorizedAt = authorizedAt;
  }

  public UUID getId() {
    return id;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public UUID getPaymentSessionId() {
    return paymentSessionId;
  }

  public String getReason() {
    return reason;
  }

  public Instant getAuthorizedAt() {
    return authorizedAt;
  }
}
