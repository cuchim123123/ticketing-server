package ticketing.inventoryreservation.modules.inventory.infrastructure.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryMetricsPort;

/** Micrometer adapter backing inventory domain invariant counters. */
public final class MicrometerInventoryMetricsAdapter implements InventoryMetricsPort {
  private final Counter conservationViolations;

  public MicrometerInventoryMetricsAdapter(MeterRegistry meterRegistry) {
    Objects.requireNonNull(meterRegistry, "meterRegistry required");
    this.conservationViolations =
        Counter.builder("ticketing_inventory_conservation_violations").register(meterRegistry);
  }

  @Override
  public void incrementConservationViolation() {
    conservationViolations.increment();
  }
}
