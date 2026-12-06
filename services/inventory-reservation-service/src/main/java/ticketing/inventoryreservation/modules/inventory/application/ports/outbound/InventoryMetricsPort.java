package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

/** Outbound port for authoritative inventory domain & invariant telemetry. */
public interface InventoryMetricsPort {
  InventoryMetricsPort NOOP = () -> {};

  void incrementConservationViolation();
}
