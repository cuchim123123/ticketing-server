package ticketing.booking.modules.booking.infrastructure.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;

public final class MicrometerBookingMetricsAdapter implements BookingMetricsPort {
  private final MeterRegistry meterRegistry;

  public MicrometerBookingMetricsAdapter(MeterRegistry meterRegistry) {
    this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry required");
    Counter.builder("ticketing_booking_transitions")
        .tag("status", "CONFIRMED")
        .register(meterRegistry);
    Counter.builder("ticketing_booking_transitions")
        .tag("status", "CANCELLED")
        .register(meterRegistry);
  }

  @Override
  public void recordBookingTransition(String status) {
    String tagValue = (status == null || status.isBlank()) ? "UNKNOWN" : status;
    Counter.builder("ticketing_booking_transitions")
        .tag("status", tagValue)
        .register(meterRegistry)
        .increment();
  }
}
