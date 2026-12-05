package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.ScriptOutputType;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;

/**
 * Executes bundled Redis Lua scripts via {@code EVALSHA} with precomputed SHA-1 digests and
 * automatic per-shard {@code SCRIPT LOAD} on {@code NOSCRIPT}, eliminating repeated full-source
 * script transmission on the hot path while tracking exact Redis RTT/command telemetry.
 */
public final class RedisLuaScriptExecutor {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLuaScriptRegistry scriptRegistry;
  private final ConcurrentHashMap<String, String> shaByScriptName = new ConcurrentHashMap<>();
  private final AtomicLong evalShaCalls = new AtomicLong();
  private final AtomicLong scriptLoads = new AtomicLong();
  private final AtomicLong totalEvalShaNanos = new AtomicLong();

  public RedisLuaScriptExecutor(
      RedisClusterConnectionManager connectionManager,
      RedisLuaScriptRegistry scriptRegistry,
      HashPort hashPort) {
    this.connectionManager =
        Objects.requireNonNull(connectionManager, "connectionManager required");
    this.scriptRegistry = Objects.requireNonNull(scriptRegistry, "scriptRegistry required");
    Objects.requireNonNull(hashPort, "hashPort required");
    for (var entry : scriptRegistry.allScripts().entrySet()) {
      shaByScriptName.put(entry.getKey(), hashPort.chainHashHex(entry.getValue()));
    }
  }

  public void preloadAllPrimaries() {
    Map<String, String> loaded =
        connectionManager.loadScriptsOnAllPrimaries(scriptRegistry.allScripts());
    shaByScriptName.putAll(loaded);
    scriptLoads.addAndGet(loaded.size());
  }

  public List<String> execute(String scriptName, String[] keys, String... args) {
    String sha = shaByScriptName.get(scriptName);
    if (sha == null) {
      throw new IllegalArgumentException("Unknown Lua script: " + scriptName);
    }
    try {
      long start = System.nanoTime();
      evalShaCalls.incrementAndGet();
      List<String> out =
          castStringList(connectionManager.sync().evalsha(sha, ScriptOutputType.MULTI, keys, args));
      totalEvalShaNanos.addAndGet(System.nanoTime() - start);
      return out;
    } catch (RedisCommandExecutionException ex) {
      String msg = ex.getMessage();
      if (msg != null && msg.contains("NOSCRIPT")) {
        String loadedSha = loadOnSlotPrimary(scriptName, keys[0]);
        evalShaCalls.incrementAndGet();
        return castStringList(
            connectionManager.sync().evalsha(loadedSha, ScriptOutputType.MULTI, keys, args));
      }
      if (msg != null
          && (msg.contains("MOVED") || msg.contains("ASK") || msg.contains("CLUSTERDOWN"))) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
            "Redis cluster topology failure during Lua execution (fail-closed): " + msg);
      }
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Redis Lua execution failed for " + scriptName + ": " + msg);
    } catch (RedisException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Redis connection error during Lua execution (fail-closed): " + ex.getMessage());
    }
  }

  public long evalShaCallCount() {
    return evalShaCalls.get();
  }

  public long scriptLoadCount() {
    return scriptLoads.get();
  }

  public double averageEvalShaMillis() {
    long c = evalShaCalls.get();
    return c == 0 ? 0.0 : (totalEvalShaNanos.get() / 1_000_000.0) / c;
  }

  private String loadOnSlotPrimary(String scriptName, String firstKey) {
    String source = scriptRegistry.script(scriptName);
    String loadedSha = connectionManager.loadScriptOnSlotPrimary(firstKey, source);
    shaByScriptName.put(scriptName, loadedSha);
    scriptLoads.incrementAndGet();
    return loadedSha;
  }

  private static List<String> castStringList(Object raw) {
    if (raw instanceof List<?> list) {
      return list.stream().map(v -> v == null ? "" : v.toString()).toList();
    }
    return List.of();
  }
}
