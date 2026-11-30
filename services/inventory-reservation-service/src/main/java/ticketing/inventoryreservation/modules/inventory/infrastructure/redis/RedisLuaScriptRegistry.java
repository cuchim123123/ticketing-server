package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Loads and validates all co-located Redis Cluster Lua scripts bundled in classpath:lua/*.lua. */
public final class RedisLuaScriptRegistry {
  private static final List<String> REQUIRED_SCRIPTS =
      List.of(
          "initialize_capacity.lua",
          "prepare_allocation.lua",
          "reserve.lua",
          "commit.lua",
          "release.lua",
          "finalize_guard.lua",
          "restore_or_retire.lua",
          "transfer_source_debit.lua",
          "transfer_destination_credit.lua",
          "close_campaign.lua",
          "lane_control_and_binding.lua");

  private final Map<String, String> scripts;

  public RedisLuaScriptRegistry() {
    Map<String, String> loaded = new LinkedHashMap<>();
    for (String name : REQUIRED_SCRIPTS) {
      String resource = "lua/" + name;
      try (InputStream in =
          RedisLuaScriptRegistry.class.getClassLoader().getResourceAsStream(resource)) {
        if (in == null) {
          throw new IllegalStateException("Missing required Redis Lua script: " + resource);
        }
        String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        if (content.isBlank()) {
          throw new IllegalStateException("Empty Redis Lua script: " + resource);
        }
        loaded.put(name, content);
      } catch (IOException ex) {
        throw new IllegalStateException("Failed loading Redis Lua script: " + resource, ex);
      }
    }
    this.scripts = Map.copyOf(loaded);
  }

  public Map<String, String> allScripts() {
    return scripts;
  }

  public String script(String name) {
    String body = scripts.get(name);
    if (body == null) {
      throw new IllegalArgumentException("Unknown Lua script: " + name);
    }
    return body;
  }
}
