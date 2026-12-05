package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.util.UUID;

public interface InventoryIdGenerator {
  UUID nextId();

  UUID deterministicUuid(String seed);
}
