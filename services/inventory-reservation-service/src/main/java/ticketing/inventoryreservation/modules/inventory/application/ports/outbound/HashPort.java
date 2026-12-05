package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

public interface HashPort {
  String sha256Hex(String input);

  /**
   * Cryptographic chain hash matching Redis Lua {@code redis.sha1hex(...)} so DynamoDB and recovery
   * can independently recompute and verify every Lua-produced sequence hash chain.
   */
  String chainHashHex(String input);
}
