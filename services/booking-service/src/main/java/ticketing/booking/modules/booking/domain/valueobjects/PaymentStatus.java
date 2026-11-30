package ticketing.booking.modules.booking.domain.valueobjects;

public enum PaymentStatus {
  PENDING,
  SESSION_READY,
  COLLECTED,
  FAILED,
  RELEASE_AUTHORIZED,
  REFUND_REQUESTED,
  REFUNDED,
  QUARANTINED
}
