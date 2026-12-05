package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.util.List;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

/** Translates Redis Lua multi-bulk replies into typed receipts or domain exceptions. */
final class RedisLuaResponseParser {
  private RedisLuaResponseParser() {}

  static LaneMutationReceipt parseStandardReceipt(LaneKey laneKey, List<String> res) {
    checkLuaError(res);
    String mode = res.get(1);
    if ("REPLAY".equals(mode)) {
      String[] parts = res.get(2).split("\\|", 3);
      long repEpoch = Long.parseLong(parts[0]);
      long repSeq = Long.parseLong(parts[1]);
      String outcome = parts.length >= 3 ? parts[2] : "REPLAY";
      long ackedSeq = Long.parseLong(res.get(3));
      return new LaneMutationReceipt(laneKey, repEpoch, repSeq, true, repSeq <= ackedSeq, outcome);
    }
    long resEpoch = Long.parseLong(res.get(2));
    long seq = Long.parseLong(res.get(3));
    return new LaneMutationReceipt(laneKey, resEpoch, seq, false, false, mode);
  }

  static void checkLuaError(List<String> res) {
    if (res == null || res.isEmpty()) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE, "Empty response from Redis Lua");
    }
    if ("ERR".equals(res.get(0))) {
      String code = res.size() > 1 ? res.get(1) : "INVALID_REQUEST";
      throw new InventoryDomainException(mapErrorCode(code), "Redis Lua rejected: " + code);
    }
  }

  static String[] toArray(List<String> list) {
    return list.toArray(String[]::new);
  }

  private static InventoryErrorCode mapErrorCode(String code) {
    try {
      return InventoryErrorCode.valueOf(code);
    } catch (IllegalArgumentException ex) {
      return InventoryErrorCode.INVALID_REQUEST;
    }
  }
}
