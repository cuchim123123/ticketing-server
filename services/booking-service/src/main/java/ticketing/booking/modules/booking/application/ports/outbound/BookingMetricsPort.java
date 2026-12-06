package ticketing.booking.modules.booking.application.ports.outbound;

public interface BookingMetricsPort {
  void recordBookingTransition(String status);

  static BookingMetricsPort noop() {
    return status -> {};
  }
}
