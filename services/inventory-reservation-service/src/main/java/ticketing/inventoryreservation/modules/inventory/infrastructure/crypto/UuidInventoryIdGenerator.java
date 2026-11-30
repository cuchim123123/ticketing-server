package ticketing.inventoryreservation.modules.inventory.infrastructure.crypto;

import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;

public final class UuidInventoryIdGenerator implements InventoryIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
