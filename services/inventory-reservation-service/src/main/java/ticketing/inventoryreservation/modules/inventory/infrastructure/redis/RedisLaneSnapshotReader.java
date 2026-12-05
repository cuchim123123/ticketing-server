package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Reads structured {@link LaneStateSnapshot} views from Redis Cluster hashes using authoritative
 * stored capacity {@code C} (never fabricating {@code C} as a sum of buckets).
 */
final class RedisLaneSnapshotReader {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLaneCodec codec;

  RedisLaneSnapshotReader(RedisClusterConnectionManager connectionManager, RedisLaneCodec codec) {
    this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager");
    this.codec = Objects.requireNonNull(codec, "codec");
  }

  Optional<LaneStateSnapshot> readLaneSnapshot(LaneKey laneKey, boolean includeReservations) {
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    RedisAdvancedClusterCommands<String, String> sync = connectionManager.sync();
    Map<String, String> meta = sync.hgetall(RedisLaneKeySpace.meta(tag));
    if (meta == null || meta.isEmpty() || !meta.containsKey("epoch")) {
      return Optional.empty();
    }
    long epoch = Long.parseLong(meta.getOrDefault("epoch", "1"));
    long seq = Long.parseLong(meta.getOrDefault("seq", "0"));
    String endHash = meta.getOrDefault("endHash", "GENESIS");
    LaneLifecycleState state = parseLifecycleState(meta.getOrDefault("status", "ACTIVE"));

    Map<String, String> capMap = sync.hgetall(RedisLaneKeySpace.capacity(tag));
    Map<String, String> genMap = sync.hgetall(RedisLaneKeySpace.general(tag));
    Map<String, String> dedMap = sync.hgetall(RedisLaneKeySpace.dedicated(tag));
    Map<String, String> heldMap = sync.hgetall(RedisLaneKeySpace.held(tag));
    Map<String, String> soldMap = sync.hgetall(RedisLaneKeySpace.sold(tag));
    Map<String, String> retMap = sync.hgetall(RedisLaneKeySpace.retired(tag));
    Map<String, String> trMap = sync.hgetall(RedisLaneKeySpace.transit(tag));
    Map<String, String> offerCatMap = sync.hgetall(RedisLaneKeySpace.offerCat(tag));

    Map<UUID, Map<UUID, Integer>> dedByCat = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : dedMap.entrySet()) {
      String catStr = offerCatMap.get(e.getKey());
      if (catStr != null) {
        dedByCat
            .computeIfAbsent(UUID.fromString(catStr), k -> new LinkedHashMap<>())
            .put(UUID.fromString(e.getKey()), Integer.parseInt(e.getValue()));
      }
    }

    Map<UUID, CategoryBucket> buckets = new LinkedHashMap<>();
    for (Map.Entry<String, String> capEntry : capMap.entrySet()) {
      String catStr = capEntry.getKey();
      UUID catId = UUID.fromString(catStr);
      buckets.put(
          catId,
          new CategoryBucket(
              catId,
              Integer.parseInt(capEntry.getValue()),
              Integer.parseInt(genMap.getOrDefault(catStr, "0")),
              dedByCat.getOrDefault(catId, Map.of()),
              Integer.parseInt(heldMap.getOrDefault(catStr, "0")),
              Integer.parseInt(soldMap.getOrDefault(catStr, "0")),
              Integer.parseInt(retMap.getOrDefault(catStr, "0")),
              Integer.parseInt(trMap.getOrDefault(catStr, "0"))));
    }

    Map<UUID, OfferPolicy> policies = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync.hgetall(RedisLaneKeySpace.policies(tag)).entrySet()) {
      policies.put(UUID.fromString(e.getKey()), codec.fromJson(e.getValue(), OfferPolicy.class));
    }

    Map<UUID, Integer> quota = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync.hgetall(RedisLaneKeySpace.quota(tag)).entrySet()) {
      if (!"UNBOUNDED".equals(e.getValue())) {
        quota.put(UUID.fromString(e.getKey()), Integer.parseInt(e.getValue()));
      }
    }

    Map<String, Integer> allowance = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync.hgetall(RedisLaneKeySpace.allowance(tag)).entrySet()) {
      allowance.put(e.getKey(), Integer.parseInt(e.getValue()));
    }

    Map<UUID, UUID> guards = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync.hgetall(RedisLaneKeySpace.guard(tag)).entrySet()) {
      guards.put(UUID.fromString(e.getKey()), UUID.fromString(e.getValue()));
    }

    Map<String, String> permits = new LinkedHashMap<>(sync.hgetall(RedisLaneKeySpace.permits(tag)));
    Map<String, String> ops =
        includeReservations
            ? new LinkedHashMap<>(sync.hgetall(RedisLaneKeySpace.ops(tag)))
            : Map.of();
    Map<String, String> idem =
        includeReservations
            ? new LinkedHashMap<>(sync.hgetall(RedisLaneKeySpace.idem(tag)))
            : Map.of();

    Map<UUID, ReservationSnapshot> reservations = new LinkedHashMap<>();
    if (includeReservations) {
      for (Map.Entry<String, String> e :
          sync.hgetall(RedisLaneKeySpace.resDetail(tag)).entrySet()) {
        reservations.put(
            UUID.fromString(e.getKey()), codec.fromJson(e.getValue(), ReservationSnapshot.class));
      }
    }

    Instant updatedAt =
        Instant.ofEpochMilli(
            Long.parseLong(
                meta.getOrDefault("updatedAt", Long.toString(Instant.now().toEpochMilli()))));
    return Optional.of(
        new LaneStateSnapshot(
            laneKey,
            epoch,
            seq,
            endHash,
            state,
            buckets,
            policies,
            quota,
            allowance,
            guards,
            permits,
            reservations,
            ops,
            idem,
            updatedAt));
  }

  private static LaneLifecycleState parseLifecycleState(String raw) {
    if ("FENCED".equals(raw)) {
      return LaneLifecycleState.FENCING;
    }
    try {
      return LaneLifecycleState.valueOf(raw);
    } catch (IllegalArgumentException ex) {
      return LaneLifecycleState.QUARANTINED;
    }
  }
}
