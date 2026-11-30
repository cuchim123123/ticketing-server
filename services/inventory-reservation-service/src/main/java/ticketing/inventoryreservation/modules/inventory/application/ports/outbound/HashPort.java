package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

public interface HashPort {
  String sha256Hex(String input);
}
