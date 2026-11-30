package ticketing.payment.modules.payment.domain.valueobjects;

public enum RefundStatus {
  REQUESTED,
  DISPATCHING,
  PENDING,
  CONFIRMED,
  FAILED,
  MANUAL_REQUIRED
}
