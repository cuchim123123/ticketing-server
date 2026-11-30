package ticketing.booking.modules.booking.domain.valueobjects;

public enum BookingStatus {
  PREPARING,
  CHECKOUT_OPEN,
  CONFIRMED,
  UNPAID_CLOSED,
  CANCELLATION_PENDING,
  CANCELLED,
  REFUND_PENDING,
  REFUNDED,
  QUARANTINED
}
