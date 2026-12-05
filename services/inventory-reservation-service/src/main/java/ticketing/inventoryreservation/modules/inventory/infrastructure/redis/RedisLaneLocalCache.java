package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Bounded JVM-local caches for immutable lane-epoch offer policies, performance lane counts, and
 * recent operation lookup coordinates, enabling single-RTT Redis hot-path reservations.
 */
final class RedisLaneLocalCache {
  private static final int MAX_OPERATION_INDEX_ENTRIES = 16_384;

  private final RedisClusterConnectionManager connectionManager;
  private final RedisLaneCodec codec;
  private final ConcurrentHashMap<UUID, Integer> laneCountCache = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<PolicyCacheKey, OfferPolicy> policyCache =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, OperationLocation> recentOperationIndex =
      new ConcurrentHashMap<>();

  private record PolicyCacheKey(LaneKey laneKey, long epoch, UUID offerId) {}

  private record OperationLocation(LaneKey laneKey, UUID reservationId) {}

  RedisLaneLocalCache(RedisClusterConnectionManager connectionManager, RedisLaneCodec codec) {
    this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager");
    this.codec = Objects.requireNonNull(codec, "codec");
  }

  void putPolicy(LaneKey laneKey, long epoch, OfferPolicy policy) {
    policyCache.put(new PolicyCacheKey(laneKey, epoch, policy.offerId()), policy);
  }

  void invalidateLane(LaneKey laneKey) {
    policyCache.keySet().removeIf(k -> k.laneKey().equals(laneKey));
  }

  Map<UUID, OfferPolicy> resolvePolicies(LaneKey laneKey, long epoch, List<RequestedItem> items) {
    Map<UUID, OfferPolicy> resolved = new LinkedHashMap<>();
    List<UUID> misses = new ArrayList<>();
    for (RequestedItem item : items) {
      OfferPolicy cached = policyCache.get(new PolicyCacheKey(laneKey, epoch, item.offerId()));
      if (cached != null && cached.active() && cached.offerVersion() == item.offerVersion()) {
        resolved.put(item.offerId(), cached);
      } else if (!misses.contains(item.offerId())) {
        misses.add(item.offerId());
      }
    }
    if (!misses.isEmpty()) {
      String tag = RedisLaneKeySpace.hashTag(laneKey);
      String[] fields = misses.stream().map(UUID::toString).toArray(String[]::new);
      var fetched = connectionManager.sync().hmget(RedisLaneKeySpace.policies(tag), fields);
      for (int i = 0; i < misses.size(); i++) {
        UUID offerId = misses.get(i);
        var kv = fetched.get(i);
        if (kv.hasValue() && kv.getValue() != null) {
          OfferPolicy policy = codec.fromJson(kv.getValue(), OfferPolicy.class);
          policyCache.put(new PolicyCacheKey(laneKey, epoch, offerId), policy);
          resolved.put(offerId, policy);
        }
      }
    }
    return resolved;
  }

  int configuredLaneCount(UUID performanceId) {
    Integer cached = laneCountCache.get(performanceId);
    if (cached != null && cached > 0) {
      return cached;
    }
    String raw = connectionManager.sync().get(RedisLaneKeySpace.laneCountKey(performanceId));
    if (raw == null || raw.isBlank()) {
      return 0;
    }
    int parsed = Integer.parseInt(raw);
    if (parsed > 0) {
      laneCountCache.put(performanceId, parsed);
    }
    return parsed;
  }

  void updatePerformanceLaneCount(UUID performanceId, int minLaneCount) {
    int current = configuredLaneCount(performanceId);
    if (minLaneCount > current) {
      connectionManager
          .sync()
          .set(RedisLaneKeySpace.laneCountKey(performanceId), Integer.toString(minLaneCount));
      laneCountCache.put(performanceId, minLaneCount);
    }
  }

  void mergeLocalLaneCount(UUID performanceId, int minLaneCount) {
    laneCountCache.merge(performanceId, minLaneCount, Math::max);
  }

  void indexRecentOperation(String operationId, LaneKey laneKey, UUID reservationId) {
    if (recentOperationIndex.size() >= MAX_OPERATION_INDEX_ENTRIES) {
      recentOperationIndex.clear();
    }
    recentOperationIndex.put(operationId, new OperationLocation(laneKey, reservationId));
  }

  Optional<ReservationSnapshot> findRecentOperation(
      String operationId,
      java.util.function.BiFunction<LaneKey, UUID, Optional<ReservationSnapshot>> finder) {
    OperationLocation loc = recentOperationIndex.get(operationId);
    if (loc == null) {
      return Optional.empty();
    }
    return finder.apply(loc.laneKey(), loc.reservationId());
  }
}
