package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads all 14 authoritative Redis Cluster Lua scripts bundled under {@code
 * src/main/resources/lua/}. Zero inline hidden Lua scripts exist in Java.
 */
public final class RedisLuaScriptRegistry {
  public static final List<String> SCRIPT_NAMES =
      List.of(
          "initialize_capacity.lua",
          "prepare_allocation.lua",
          "activate_policy.lua",
          "close_campaign.lua",
          "reserve.lua",
          "commit.lua",
          "release.lua",
          "finalize_guard.lua",
          "restore_or_retire.lua",
          "transfer_source_debit.lua",
          "transfer_destination_credit.lua",
          "complete_transfer_in_transit.lua",
          "lane_control_and_binding.lua",
          "ack_outbox_prefix.lua");

  private final Map<String, String> scripts;

  public RedisLuaScriptRegistry() {
    Map<String, String> loaded = new LinkedHashMap<>();
    for (String name : SCRIPT_NAMES) {
      String path = "lua/" + name;
      try (InputStream in = getClass().getClassLoader().getResourceAsStream(path)) {
        if (in == null) {
          throw new IllegalStateException("Missing bundled Lua script: " + path);
        }
        loaded.put(name, new String(in.readAllBytes(), StandardCharsets.UTF_8));
      } catch (IOException ex) {
        throw new IllegalStateException("Failed loading Lua script: " + path, ex);
      }
    }
    this.scripts = Map.copyOf(loaded);
  }

  public String script(String name) {
    String s = scripts.get(name);
    if (s == null) {
      throw new IllegalArgumentException("Unknown Lua script: " + name);
    }
    return s;
  }

  public Map<String, String> allScripts() {
    return scripts;
  }
}
