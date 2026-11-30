package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment_closure_tombstones")
public class PaymentClosureTombstoneJpaEntity {
  @Id
  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "closed_reason", nullable = false, length = 128)
  private String closedReason;

  @Column(name = "closed_at", nullable = false)
  private Instant closedAt;

  protected PaymentClosureTombstoneJpaEntity() {}

  public PaymentClosureTombstoneJpaEntity(UUID bookingId, String closedReason, Instant closedAt) {
    this.bookingId = bookingId;
    this.closedReason = closedReason;
    this.closedAt = closedAt;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public String getClosedReason() {
    return closedReason;
  }

  public Instant getClosedAt() {
    return closedAt;
  }
}
