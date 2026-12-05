package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.SlotHash;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import io.lettuce.core.cluster.models.partitions.RedisClusterNode;
import io.lettuce.core.internal.HostAndPort;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import io.lettuce.core.resource.MappingSocketAddressResolver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

/**
 * Fail-closed Redis Cluster connection lifecycle manager per ADR-01:
 *
 * <ul>
 *   <li>Disables automatic MOVED/ASK adaptive failover refresh so promoted async replicas are never
 *       silently written under an old epoch.
 *   <li>Pins each active lane to the Redis primary node ID observed when the lane epoch started; a
 *       primary node transition or topology change triggers fail-closed rejection until controlled
 *       SEAL recovery runs.
 *   <li>Enforces bounded socket and command timeouts (2s default).
 * </ul>
 */
public final class RedisClusterConnectionManager implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(RedisClusterConnectionManager.class);
  private static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(2);
  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(2);

  private final ClientResources clientResources;
  private final RedisClusterClient clusterClient;
  private final StatefulRedisClusterConnection<String, String> connection;
  private final ConcurrentHashMap<LaneKey, PinnedPrimary> pinnedPrimaries =
      new ConcurrentHashMap<>();

  private record PinnedPrimary(long epoch, String nodeId) {}

  public RedisClusterConnectionManager(
      String redisClusterNodes,
      String redisUsername,
      String redisPassword,
      String redisHostOverride) {
    List<RedisURI> uris = parseUris(redisClusterNodes, redisUsername, redisPassword);
    if (redisHostOverride != null && !redisHostOverride.isBlank()) {
      String overrideHost = redisHostOverride.trim();
      LOGGER.info("RedisClusterConnectionManager mapping cluster node hosts to {}", overrideHost);
      this.clientResources =
          DefaultClientResources.builder()
              .socketAddressResolver(
                  MappingSocketAddressResolver.create(
                      (HostAndPort hp) -> HostAndPort.of(overrideHost, hp.getPort())))
              .build();
    } else {
      this.clientResources = DefaultClientResources.create();
    }
    this.clusterClient = RedisClusterClient.create(clientResources, uris);
    // ADR-01 Fail-Closed: disable adaptive MOVED/ASK topology refresh & autoReconnect failover.
    ClusterTopologyRefreshOptions refreshOptions =
        ClusterTopologyRefreshOptions.builder()
            .enablePeriodicRefresh(false)
            .dynamicRefreshSources(false)
            .build();
    ClusterClientOptions clientOptions =
        ClusterClientOptions.builder()
            .topologyRefreshOptions(refreshOptions)
            .autoReconnect(false)
            .socketOptions(
                SocketOptions.builder().connectTimeout(CONNECT_TIMEOUT).keepAlive(true).build())
            .timeoutOptions(TimeoutOptions.enabled(COMMAND_TIMEOUT))
            .validateClusterNodeMembership(true)
            .build();
    this.clusterClient.setOptions(clientOptions);
    this.connection = clusterClient.connect();
  }

  public RedisAdvancedClusterCommands<String, String> sync() {
    if (!connection.isOpen()) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Redis cluster connection is closed; failing closed pending recovery");
    }
    return connection.sync();
  }

  public Map<String, String> loadScriptsOnAllPrimaries(Map<String, String> scriptsByName) {
    if (!connection.isOpen()) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Redis cluster connection is closed; failing closed pending recovery");
    }
    Map<String, String> loadedShas = new LinkedHashMap<>();
    for (RedisClusterNode node : connection.getPartitions()) {
      if (!node.is(RedisClusterNode.NodeFlag.UPSTREAM)) {
        continue;
      }
      var nodeSync = connection.getConnection(node.getNodeId()).sync();
      for (Map.Entry<String, String> entry : scriptsByName.entrySet()) {
        loadedShas.put(entry.getKey(), nodeSync.scriptLoad(entry.getValue()));
      }
    }
    return loadedShas;
  }

  public String loadScriptOnSlotPrimary(String firstKey, String source) {
    if (!connection.isOpen()) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Redis cluster connection is closed; failing closed pending recovery");
    }
    int slot = SlotHash.getSlot(firstKey);
    RedisClusterNode node = connection.getPartitions().getPartitionBySlot(slot);
    if (node != null) {
      return connection.getConnection(node.getNodeId()).sync().scriptLoad(source);
    }
    return connection.sync().scriptLoad(source);
  }

  /**
   * Verifies that the slot primary for {@code laneKey} has not changed incarnation since this epoch
   * began. Any primary change fails closed so an old epoch cannot write to a promoted replica.
   */
  public void verifyPrimaryPinned(LaneKey laneKey, long epoch) {
    Objects.requireNonNull(laneKey, "laneKey required");
    String currentPrimary = resolveSlotPrimaryNodeId(RedisLaneKeySpace.hashTag(laneKey));
    if (currentPrimary == null) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "No healthy Redis primary for lane " + laneKey.fifoGroupId());
    }
    PinnedPrimary existing = pinnedPrimaries.get(laneKey);
    if (existing == null || existing.epoch() < epoch) {
      pinnedPrimaries.put(laneKey, new PinnedPrimary(epoch, currentPrimary));
      return;
    }
    if (existing.epoch() == epoch && !existing.nodeId().equals(currentPrimary)) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Redis primary incarnation changed for lane "
              + laneKey.fifoGroupId()
              + " epoch="
              + epoch
              + " expected="
              + existing.nodeId()
              + " actual="
              + currentPrimary);
    }
  }

  public void unpinLane(LaneKey laneKey) {
    pinnedPrimaries.remove(laneKey);
  }

  public String resolveSlotPrimaryNodeId(String hashTaggedKey) {
    int slot = SlotHash.getSlot(hashTaggedKey);
    RedisClusterNode node = clusterClient.getPartitions().getPartitionBySlot(slot);
    if (node == null || !node.is(RedisClusterNode.NodeFlag.UPSTREAM)) {
      return null;
    }
    return node.getNodeId();
  }

  /** Explicit controlled topology refresh used ONLY during controlled recovery after SEAL. */
  public void refreshTopologyForRecovery() {
    try {
      clusterClient.refreshPartitions();
    } catch (RedisException ex) {
      LOGGER.warn("Controlled Redis topology refresh failed: {}", ex.getMessage());
    }
  }

  @Override
  public void close() {
    try {
      connection.close();
    } finally {
      clusterClient.shutdown();
      clientResources.shutdown();
    }
  }

  private static List<RedisURI> parseUris(String nodesCsv, String user, String pass) {
    List<RedisURI> uris = new ArrayList<>();
    for (String raw : nodesCsv.split(",")) {
      String trimmed = raw.trim();
      if (trimmed.isEmpty()) {
        continue;
      }
      boolean ssl = false;
      if (trimmed.startsWith("rediss://")) {
        ssl = true;
        trimmed = trimmed.substring("rediss://".length());
      } else if (trimmed.startsWith("redis://")) {
        trimmed = trimmed.substring("redis://".length());
      }
      int slashIdx = trimmed.indexOf('/');
      if (slashIdx >= 0) {
        trimmed = trimmed.substring(0, slashIdx);
      }
      String[] hp = trimmed.split(":");
      String host = hp[0].trim();
      int port = hp.length > 1 ? Integer.parseInt(hp[1].trim()) : 6379;
      RedisURI.Builder builder =
          RedisURI.builder()
              .withHost(host)
              .withPort(port)
              .withSsl(ssl)
              .withTimeout(COMMAND_TIMEOUT);
      if (user != null && !user.isBlank() && pass != null && !pass.isBlank()) {
        builder.withAuthentication(user, pass.toCharArray());
      } else if (pass != null && !pass.isBlank()) {
        builder.withPassword(pass.toCharArray());
      }
      uris.add(builder.build());
    }
    if (uris.isEmpty()) {
      throw new IllegalArgumentException("At least one Redis Cluster node URI is required");
    }
    return uris;
  }
}
