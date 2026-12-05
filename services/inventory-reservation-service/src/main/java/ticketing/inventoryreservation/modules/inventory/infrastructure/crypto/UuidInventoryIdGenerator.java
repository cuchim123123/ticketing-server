package ticketing.inventoryreservation.modules.inventory.infrastructure.crypto;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;

public final class UuidInventoryIdGenerator implements InventoryIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }

  @Override
  public UUID deterministicUuid(String seed) {
    return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
  }
}
