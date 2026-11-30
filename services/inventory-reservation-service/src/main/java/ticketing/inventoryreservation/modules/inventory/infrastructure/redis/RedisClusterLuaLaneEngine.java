package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import io.lettuce.core.internal.HostAndPort;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import io.lettuce.core.resource.DnsResolvers;
import io.lettuce.core.resource.MappingSocketAddressResolver;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Production Lettuce Redis Cluster Lua engine executing the 11 bundled ADR-01/ADR-02 Lua scripts
 * atomically inside hash-tagged slots {@code {perf:<performanceId>:lane:<laneId>}}.
 */
public final class RedisClusterLuaLaneEngine implements InventoryLaneEnginePort, AutoCloseable {
  private static final String ACTIVATE_POLICY_LUA =
      """
      local expectedEpoch = tonumber(ARGV[1])
      local nowSec = tonumber(ARGV[2])
      local opId = ARGV[3]
      local offerId = ARGV[4]
      local policyJson = ARGV[5]
      local quotaCap = ARGV[6]
      local payloadHash = ARGV[7]
      if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
         or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
        return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
      end
      local existing = redis.call("HGET", KEYS[4], opId)
      if existing then
        return {"OK", "REPLAY", existing}
      end
      redis.call("HSET", KEYS[2], offerId, policyJson)
      if quotaCap ~= "" and redis.call("HEXISTS", KEYS[3], offerId) == 0 then
        redis.call("HSET", KEYS[3], offerId, quotaCap)
      end
      local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
      local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
      local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
      redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
      redis.call("HSET", KEYS[4], opId, tostring(seq))
      redis.call("RPUSH", KEYS[5], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|ACTIVATE_POLICY|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec))
      return {"OK", "ACTIVE", tostring(seq), priorHash, endHash}
      """;

  private final ClientResources clientResources;
  private final RedisClusterClient clusterClient;
  private final RedisLuaScriptRegistry scriptRegistry;
  private final HashPort hashPort;
  private final ObjectMapper objectMapper;
  private final Map<String, String> scriptShaCache = new ConcurrentHashMap<>();
  private final Map<LaneKey, ReentrantLock> laneOrderLocks = new ConcurrentHashMap<>();
  private volatile StatefulRedisClusterConnection<String, String> connection;

  @Override
  public <T> T executeSerialized(LaneKey laneKey, Supplier<T> action) {
    ReentrantLock lock = laneOrderLocks.computeIfAbsent(laneKey, k -> new ReentrantLock());
    lock.lock();
    try {
      return action.get();
    } finally {
      lock.unlock();
    }
  }

  public RedisClusterLuaLaneEngine(
      String clusterNodesCsv,
      String username,
      String password,
      String hostOverride,
      RedisLuaScriptRegistry scriptRegistry,
      HashPort hashPort,
      ObjectMapper objectMapper) {
    this.scriptRegistry = Objects.requireNonNull(scriptRegistry, "scriptRegistry required");
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");

    List<RedisURI> uris = parseUris(clusterNodesCsv, username, password);
    DefaultClientResources.Builder resBuilder = DefaultClientResources.builder();
    if (hostOverride != null && !hostOverride.isBlank()) {
      String override = hostOverride.trim();
      MappingSocketAddressResolver resolver =
          MappingSocketAddressResolver.create(
              DnsResolvers.JVM_DEFAULT,
              hostAndPort -> HostAndPort.of(override, hostAndPort.getPort()));
      resBuilder.socketAddressResolver(resolver);
    }
    this.clientResources = resBuilder.build();
    this.clusterClient = RedisClusterClient.create(clientResources, uris);
    ClusterTopologyRefreshOptions topologyOptions =
        ClusterTopologyRefreshOptions.builder()
            .enableAllAdaptiveRefreshTriggers()
            .enablePeriodicRefresh(Duration.ofSeconds(15))
            .build();
    this.clusterClient.setOptions(
        ClusterClientOptions.builder()
            .topologyRefreshOptions(topologyOptions)
            .autoReconnect(true)
            .build());
  }

  private RedisAdvancedClusterCommands<String, String> sync() {
    StatefulRedisClusterConnection<String, String> conn = connection;
    if (conn == null || !conn.isOpen()) {
      synchronized (this) {
        conn = connection;
        if (conn == null || !conn.isOpen()) {
          conn = clusterClient.connect();
          connection = conn;
        }
      }
    }
    return conn.sync();
  }

  @Override
  public Optional<MutationBatch> initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now) {
    String tag = tag(laneKey);
    String payloadHash = hashPort.sha256Hex("INIT:" + operationId);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":stock:held",
      tag + ":stock:sold",
      tag + ":stock:retired",
      tag + ":stock:transit",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv = new ArrayList<>();
    argv.add(operationId);
    argv.add(Long.toString(epoch));
    argv.add(Long.toString(now.getEpochSecond()));
    argv.add(payloadHash);
    for (Map.Entry<UUID, Integer> e : initialGeneralByCategory.entrySet()) {
      argv.add(e.getKey().toString());
      argv.add(Integer.toString(e.getValue()));
    }
    List<String> res = evalBundled("initialize_capacity.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    updatePerformanceLaneCount(laneKey);
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.INIT_CAPACITY,
            null,
            "{\"op\":\"" + operationId + "\"}",
            now));
  }

  @Override
  public Optional<MutationBatch> prepareDedicatedAllocation(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now) {
    String tag = tag(laneKey);
    String payloadHash =
        hashPort.sha256Hex("PREP:" + operationId + ":" + offerId + ":" + dedicatedDelta);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":quota",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv =
        List.of(
            Long.toString(epoch),
            Long.toString(now.getEpochSecond()),
            operationId,
            categoryId.toString(),
            offerId.toString(),
            Integer.toString(dedicatedDelta),
            quantityCap == null ? "UNBOUNDED" : Integer.toString(quantityCap),
            payloadHash);
    List<String> res = evalBundled("prepare_allocation.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    sync().hset(tag + ":offer_cat", offerId.toString(), categoryId.toString());
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.PREPARE_ALLOCATION,
            null,
            "{\"offerId\":\"" + offerId + "\",\"dedicatedDelta\":" + dedicatedDelta + "}",
            now));
  }

  @Override
  public Optional<MutationBatch> activateOfferPolicy(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now) {
    String tag = tag(laneKey);
    String payloadHash =
        hashPort.sha256Hex(
            "ACT:" + operationId + ":" + policy.offerId() + ":" + policy.offerVersion());
    String[] keys = {
      tag + ":meta", tag + ":policies", tag + ":quota", tag + ":ops", tag + ":pending"
    };
    List<String> argv =
        List.of(
            Long.toString(epoch),
            Long.toString(now.getEpochSecond()),
            operationId,
            policy.offerId().toString(),
            toJson(policy),
            policy.quantityCap() == null ? "UNBOUNDED" : Integer.toString(policy.quantityCap()),
            payloadHash);
    List<String> res = evalScript("activate_policy_inline", ACTIVATE_POLICY_LUA, keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    sync().hset(tag + ":offer_cat", policy.offerId().toString(), policy.categoryId().toString());
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.ACTIVATE_POLICY,
            null,
            "{\"offerId\":\"" + policy.offerId() + "\",\"ver\":" + policy.offerVersion() + "}",
            now));
  }

  @Override
  public Optional<MutationBatch> closeCampaign(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now) {
    String tag = tag(laneKey);
    Map<String, String> allPolicies = sync().hgetall(tag + ":policies");
    List<String> offerCatPairs = new ArrayList<>();
    List<OfferPolicy> updatedPolicies = new ArrayList<>();
    for (String json : allPolicies.values()) {
      OfferPolicy p = fromJson(json, OfferPolicy.class);
      if (p.campaignId().equals(campaignId)) {
        offerCatPairs.add(p.offerId().toString());
        offerCatPairs.add(p.categoryId().toString());
        updatedPolicies.add(
            new OfferPolicy(
                p.offerId(),
                p.campaignId(),
                p.performanceId(),
                p.categoryId(),
                p.offerVersion(),
                p.priceMinorUnits(),
                p.currency(),
                p.sourceType(),
                p.quantityCap(),
                p.startsAt(),
                p.endsAt(),
                p.lastSellableAt(),
                p.checkInClosesAt(),
                p.checkoutDurationSeconds(),
                p.customerLimit(),
                p.requiresPermit(),
                false));
      }
    }
    String payloadHash = hashPort.sha256Hex("CLOSE:" + operationId + ":" + campaignId);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv = new ArrayList<>();
    argv.add(Long.toString(epoch));
    argv.add(Long.toString(now.getEpochSecond()));
    argv.add(operationId);
    argv.add(payloadHash);
    argv.addAll(offerCatPairs);
    List<String> res = evalBundled("close_campaign.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    for (OfferPolicy inactive : updatedPolicies) {
      sync().hset(tag + ":policies", inactive.offerId().toString(), toJson(inactive));
    }
    int reclaimed = Integer.parseInt(res.get(2));
    long seq = Long.parseLong(res.get(3));
    String priorHash = res.get(4);
    String endHash = res.get(5);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.CLOSE_CAMPAIGN,
            null,
            "{\"campaignId\":\"" + campaignId + "\",\"reclaimed\":" + reclaimed + "}",
            now));
  }

  @Override
  public LuaReserveExecution executeReserveAndFreeze(
      LaneKey laneKey,
      LaneLease lease,
      UUID customerId,
      UUID campaignId,
      String idempotencyKey,
      String canonicalFingerprint,
      String operationId,
      UUID candidateReservationId,
      List<RequestedItem> items,
      Instant authLeaseExpiresAt,
      String permitBindingKey,
      Instant permitExpiresAt,
      Instant now) {
    String tag = tag(laneKey);
    // Load policies for requested offers (co-located hash in same Redis Cluster slot)
    long salesStart = Long.MIN_VALUE;
    long salesEnd = Long.MAX_VALUE;
    long lastSellable = Long.MAX_VALUE;
    long checkInCloses = Long.MAX_VALUE;
    int checkoutDur = 0;
    int customerLimit = Integer.MAX_VALUE;
    boolean requiresPermit = false;
    List<ReservationLine> lines = new ArrayList<>();

    for (RequestedItem req : items) {
      String pJson = sync().hget(tag + ":policies", req.offerId().toString());
      if (pJson == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.SALES_WINDOW_CLOSED,
            "Offer is not active in effective campaign policy: " + req.offerId());
      }
      OfferPolicy p = fromJson(pJson, OfferPolicy.class);
      if (!p.campaignId().equals(campaignId) || !p.active()) {
        throw new InventoryDomainException(
            InventoryErrorCode.SALES_WINDOW_CLOSED,
            "Offer is not active in effective campaign policy: " + req.offerId());
      }
      if (p.offerVersion() != req.offerVersion()) {
        throw new InventoryDomainException(
            InventoryErrorCode.STALE_OFFER_VERSION, "Offer version mismatch for " + req.offerId());
      }
      salesStart = Math.max(salesStart, p.startsAt().getEpochSecond());
      salesEnd = Math.min(salesEnd, p.endsAt().getEpochSecond());
      lastSellable = Math.min(lastSellable, p.lastSellableAt().getEpochSecond());
      checkInCloses = Math.min(checkInCloses, p.checkInClosesAt().getEpochSecond());
      checkoutDur = Math.max(checkoutDur, p.checkoutDurationSeconds());
      customerLimit = Math.min(customerLimit, p.customerLimit());
      requiresPermit = requiresPermit || p.requiresPermit();
      lines.add(
          new ReservationLine(
              p.offerId(),
              p.categoryId(),
              req.quantity(),
              p.priceMinorUnits(),
              p.currency(),
              p.sourceType()));
    }

    String payloadHash =
        hashPort.sha256Hex("RES:" + candidateReservationId + ":" + canonicalFingerprint);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":stock:held",
      tag + ":quota",
      tag + ":allowance",
      tag + ":guard",
      tag + ":permits",
      tag + ":idem",
      tag + ":reservations",
      tag + ":pending"
    };
    List<String> argv = new ArrayList<>();
    argv.add(Long.toString(lease.epoch()));
    argv.add(Long.toString(now.getEpochSecond()));
    argv.add(Long.toString(lease.leaseNotAfter().getEpochSecond()));
    argv.add(Long.toString(salesStart));
    argv.add(Long.toString(salesEnd));
    argv.add(Long.toString(lastSellable));
    argv.add(Long.toString(checkInCloses));
    argv.add(Integer.toString(checkoutDur));
    Instant effectiveAuthLease =
        authLeaseExpiresAt != null ? authLeaseExpiresAt : now.plusSeconds(60L);
    argv.add(Long.toString(effectiveAuthLease.getEpochSecond()));
    argv.add(requiresPermit ? "1" : "0");
    argv.add(permitBindingKey == null ? "" : permitBindingKey);
    argv.add(permitExpiresAt == null ? "0" : Long.toString(permitExpiresAt.getEpochSecond()));
    argv.add(customerId.toString());
    argv.add(campaignId.toString());
    argv.add(Integer.toString(customerLimit));
    argv.add(idempotencyKey);
    argv.add(canonicalFingerprint);
    argv.add(candidateReservationId.toString());
    argv.add(operationId);
    argv.add(payloadHash);
    for (ReservationLine l : lines) {
      argv.add(l.offerId().toString());
      argv.add(l.categoryId().toString());
      argv.add(l.sourceType().name());
      argv.add(Integer.toString(l.quantity()));
    }

    List<String> res = evalBundled("reserve.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      String storedPayload = res.get(2);
      String existingResId = storedPayload.split("\\|", -1)[0];
      String detailJson = sync().hget(tag + ":res_detail", existingResId);
      if (detailJson == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.RESERVATION_NOT_FOUND, "Replayed reservation detail missing");
      }
      ReservationSnapshot existing = fromJson(detailJson, ReservationSnapshot.class);
      String unackedJson = sync().hget(tag + ":batches", Long.toString(existing.sequence()));
      MutationBatch unacked =
          unackedJson == null ? null : fromJson(unackedJson, MutationBatch.class);
      return new LuaReserveExecution(true, existing, Optional.ofNullable(unacked));
    }

    UUID reservationId = UUID.fromString(res.get(2));
    long epoch = Long.parseLong(res.get(3));
    long seq = Long.parseLong(res.get(4));
    Instant acceptedAt = Instant.ofEpochSecond(Long.parseLong(res.get(5)));
    Instant checkoutDeadline = Instant.ofEpochSecond(Long.parseLong(res.get(6)));
    String priorHash = res.get(7);
    String endHash = res.get(8);

    ReservationSnapshot snapshot =
        new ReservationSnapshot(
            reservationId,
            operationId,
            idempotencyKey,
            canonicalFingerprint,
            campaignId,
            laneKey.performanceId(),
            customerId,
            laneKey.laneId(),
            epoch,
            seq,
            ReservationStatus.PROVISIONAL,
            acceptedAt,
            checkoutDeadline,
            lines);
    MutationBatch batch =
        buildBatch(
            laneKey,
            epoch,
            lease.ownerInstanceId(),
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.RESERVE,
            reservationId,
            toJson(snapshot),
            acceptedAt);

    String snapJson = toJson(snapshot);
    sync().hset(tag + ":res_detail", reservationId.toString(), snapJson);
    sync().hset(tag + ":batches", Long.toString(seq), toJson(batch));
    sync().set("inv:op:" + operationId, snapJson);
    return new LuaReserveExecution(false, snapshot, Optional.of(batch));
  }

  @Override
  public Optional<MutationBatch> executeCommit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now) {
    String tag = tag(laneKey);
    ReservationSnapshot snap =
        findReservation(laneKey, reservationId)
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.RESERVATION_NOT_FOUND,
                        "Unknown reservation " + reservationId));
    String payloadHash = hashPort.sha256Hex("COM:" + operationId + ":" + reservationId);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:held",
      tag + ":stock:sold",
      tag + ":reservations",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv = new ArrayList<>();
    argv.add(Long.toString(epoch));
    argv.add(Long.toString(now.getEpochSecond()));
    argv.add(operationId);
    argv.add(reservationId.toString());
    argv.add(payloadHash);
    for (ReservationLine line : snap.lines()) {
      argv.add(line.categoryId().toString());
      argv.add(Integer.toString(line.quantity()));
    }
    List<String> res = evalBundled("commit.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    ReservationSnapshot committed = withStatus(snap, ReservationStatus.COMMITTED);
    sync().hset(tag + ":res_detail", reservationId.toString(), toJson(committed));
    sync().set("inv:op:" + snap.operationId(), toJson(committed));
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.COMMIT,
            reservationId,
            toJson(committed),
            now));
  }

  @Override
  public Optional<MutationBatch> executeRelease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now) {
    String tag = tag(laneKey);
    ReservationSnapshot snap =
        findReservation(laneKey, reservationId)
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.RESERVATION_NOT_FOUND,
                        "Unknown reservation " + reservationId));
    boolean dedicatedActive = isCampaignDedicatedActive(tag, snap.lines());
    String payloadHash =
        hashPort.sha256Hex(
            "REL:" + operationId + ":" + reservationId + ":" + releaseAuthorizationId);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":stock:held",
      tag + ":stock:retired",
      tag + ":quota",
      tag + ":allowance",
      tag + ":guard",
      tag + ":reservations",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv = new ArrayList<>();
    argv.add(Long.toString(epoch));
    argv.add(Long.toString(now.getEpochSecond()));
    argv.add(operationId);
    argv.add(reservationId.toString());
    argv.add(releaseAuthorizationId == null ? "" : releaseAuthorizationId);
    argv.add(snap.customerId().toString());
    argv.add(snap.campaignId().toString());
    argv.add(stillSellable ? "1" : "0");
    argv.add(dedicatedActive ? "1" : "0");
    argv.add(payloadHash);
    for (ReservationLine line : snap.lines()) {
      argv.add(line.offerId().toString());
      argv.add(line.categoryId().toString());
      argv.add(line.sourceType().name());
      argv.add(Integer.toString(line.quantity()));
    }
    List<String> res = evalBundled("release.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    ReservationSnapshot released = withStatus(snap, ReservationStatus.RELEASED);
    sync().hset(tag + ":res_detail", reservationId.toString(), toJson(released));
    sync().set("inv:op:" + snap.operationId(), toJson(released));
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.RELEASE,
            reservationId,
            toJson(released),
            now));
  }

  @Override
  public Optional<MutationBatch> executeFinalizeGuard(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now) {
    String tag = tag(laneKey);
    String payloadHash = hashPort.sha256Hex("FG:" + operationId + ":" + customerId);
    String[] keys = {tag + ":meta", tag + ":guard", tag + ":ops", tag + ":pending"};
    List<String> argv =
        List.of(
            Long.toString(epoch),
            Long.toString(now.getEpochSecond()),
            operationId,
            customerId.toString(),
            reservationId.toString(),
            payloadHash);
    List<String> res = evalBundled("finalize_guard.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            MutationType.FINALIZE_GUARD,
            reservationId,
            "{\"customerId\":\"" + customerId + "\"}",
            now));
  }

  @Override
  public Optional<MutationBatch> executeRestoreOrRetire(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now) {
    String tag = tag(laneKey);
    ReservationSnapshot snap =
        findReservation(laneKey, reservationId)
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.RESERVATION_NOT_FOUND,
                        "Unknown reservation " + reservationId));
    boolean dedicatedActive = isCampaignDedicatedActive(tag, snap.lines());
    String payloadHash =
        hashPort.sha256Hex("RR:" + operationId + ":" + reservationId + ":" + eligibleForResale);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":stock:sold",
      tag + ":stock:retired",
      tag + ":quota",
      tag + ":allowance",
      tag + ":reservations",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv = new ArrayList<>();
    argv.add(Long.toString(epoch));
    argv.add(Long.toString(now.getEpochSecond()));
    argv.add(operationId);
    argv.add(reservationId.toString());
    argv.add(snap.customerId().toString());
    argv.add(snap.campaignId().toString());
    argv.add(eligibleForResale ? "1" : "0");
    argv.add(dedicatedActive ? "1" : "0");
    argv.add(payloadHash);
    for (ReservationLine line : snap.lines()) {
      argv.add(line.offerId().toString());
      argv.add(line.categoryId().toString());
      argv.add(line.sourceType().name());
      argv.add(Integer.toString(line.quantity()));
    }
    List<String> res = evalBundled("restore_or_retire.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    MutationType mType = "RESTORE".equals(res.get(1)) ? MutationType.RESTORE : MutationType.RETIRE;
    long seq = Long.parseLong(res.get(2));
    String priorHash = res.get(3);
    String endHash = res.get(4);
    ReservationSnapshot updated =
        withStatus(
            snap,
            eligibleForResale
                ? ReservationStatus.REFUNDED_RESTORED
                : ReservationStatus.REFUNDED_RETIRED);
    sync().hset(tag + ":res_detail", reservationId.toString(), toJson(updated));
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            operationId,
            mType,
            reservationId,
            toJson(updated),
            now));
  }

  @Override
  public Optional<MutationBatch> executeTransferSourceDebit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now) {
    String tag = tag(laneKey);
    String payloadHash = hashPort.sha256Hex("XFER_DEBIT:" + transferId + ":" + quantity);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":stock:transit",
      tag + ":quota",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv =
        List.of(
            Long.toString(epoch),
            Long.toString(now.getEpochSecond()),
            transferId.toString(),
            categoryId.toString(),
            offerId == null ? "" : offerId.toString(),
            sourceType.name(),
            Integer.toString(quantity),
            Integer.toString(quotaQuantity),
            payloadHash);
    List<String> res = evalBundled("transfer_source_debit.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    long seq = Long.parseLong(res.get(3));
    String priorHash = res.get(4);
    String endHash = res.get(5);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            "XFER_DEBIT:" + transferId,
            MutationType.TRANSFER_SOURCE_DEBIT,
            null,
            "{\"transferId\":\"" + transferId + "\",\"qty\":" + quantity + "}",
            now));
  }

  @Override
  public Optional<MutationBatch> executeTransferDestinationCredit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      String sourceDebitProof,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now) {
    String tag = tag(laneKey);
    String payloadHash = hashPort.sha256Hex("XFER_CREDIT:" + transferId + ":" + sourceDebitProof);
    String[] keys = {
      tag + ":meta",
      tag + ":stock:general",
      tag + ":stock:dedicated",
      tag + ":quota",
      tag + ":ops",
      tag + ":pending"
    };
    List<String> argv =
        List.of(
            Long.toString(epoch),
            Long.toString(now.getEpochSecond()),
            transferId.toString(),
            sourceDebitProof == null ? "" : sourceDebitProof,
            categoryId.toString(),
            offerId == null ? "" : offerId.toString(),
            sourceType.name(),
            Integer.toString(quantity),
            Integer.toString(quotaQuantity),
            payloadHash);
    List<String> res = evalBundled("transfer_destination_credit.lua", keys, argv);
    if ("REPLAY".equals(res.get(1))) {
      return Optional.empty();
    }
    long seq = Long.parseLong(res.get(3));
    String priorHash = res.get(4);
    String endHash = res.get(5);
    return Optional.of(
        buildBatch(
            laneKey,
            epoch,
            ownerInstanceId,
            seq,
            priorHash,
            endHash,
            payloadHash,
            "XFER_CREDIT:" + transferId,
            MutationType.TRANSFER_DEST_CREDIT,
            null,
            "{\"transferId\":\"" + transferId + "\",\"proof\":\"" + sourceDebitProof + "\"}",
            now));
  }

  @Override
  public void completeTransferSourceInTransit(
      LaneKey sourceLaneKey, UUID transferId, UUID categoryId, int quantity) {
    String tag = tag(sourceLaneKey);
    String doneKey = "XFER_SETTLED:" + transferId;
    Boolean first = sync().hsetnx(tag + ":ops", doneKey, "1");
    if (Boolean.TRUE.equals(first)) {
      sync().hincrby(tag + ":stock:transit", categoryId.toString(), -quantity);
    }
  }

  @Override
  public String executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      Instant now) {
    String tag = tag(laneKey);
    String action = revoke ? "REVOKE_BINDING" : "INSTALL_BINDING";
    String payloadHash = hashPort.sha256Hex(action + ":" + operationId + ":" + bindingKey);
    String[] keys = {tag + ":meta", tag + ":permits", tag + ":ops", tag + ":pending"};
    List<String> argv =
        List.of(
            action,
            Long.toString(epoch),
            Long.toString(now.getEpochSecond()),
            operationId,
            bindingKey,
            "",
            payloadHash);
    List<String> res = evalBundled("lane_control_and_binding.lua", keys, argv);
    return res.get(1);
  }

  @Override
  public void fenceLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    String tag = tag(laneKey);
    String[] keys = {tag + ":meta", tag + ":permits", tag + ":ops", tag + ":pending"};
    List<String> argv =
        List.of(
            "FENCE_LANE",
            Long.toString(expectedEpoch),
            Long.toString(now.getEpochSecond()),
            "FENCE:" + expectedEpoch,
            "",
            "",
            "FENCE");
    evalBundled("lane_control_and_binding.lua", keys, argv);
  }

  @Override
  public void markDurableAck(LaneKey laneKey, long epoch, long ackedThroughSeq) {
    String tag = tag(laneKey);
    Map<String, String> batches = sync().hgetall(tag + ":batches");
    if (batches == null || batches.isEmpty()) {
      return;
    }
    for (Map.Entry<String, String> entry : batches.entrySet()) {
      long seq = Long.parseLong(entry.getKey());
      if (seq <= ackedThroughSeq) {
        MutationBatch batch = fromJson(entry.getValue(), MutationBatch.class);
        if (batch.epoch() == epoch) {
          for (MutationRecord rec : batch.records()) {
            if (rec.reservationId() != null) {
              String resKey = rec.reservationId().toString();
              String detailJson = sync().hget(tag + ":res_detail", resKey);
              if (detailJson != null) {
                ReservationSnapshot snap = fromJson(detailJson, ReservationSnapshot.class);
                if (snap.epoch() == epoch
                    && snap.sequence() <= ackedThroughSeq
                    && snap.status() == ReservationStatus.PROVISIONAL) {
                  ReservationSnapshot held = withStatus(snap, ReservationStatus.HELD);
                  String json = toJson(held);
                  sync().hset(tag + ":res_detail", resKey, json);
                  sync().set("inv:op:" + snap.operationId(), json);
                }
              }
            }
          }
        }
        sync().hdel(tag + ":batches", entry.getKey());
      }
    }
  }

  @Override
  public Optional<LaneStateSnapshot> snapshotLane(LaneKey laneKey) {
    return buildLaneSnapshot(laneKey, true);
  }

  @Override
  public Optional<LaneStateSnapshot> snapshotLaneCompact(LaneKey laneKey) {
    return buildLaneSnapshot(laneKey, false);
  }

  private Optional<LaneStateSnapshot> buildLaneSnapshot(
      LaneKey laneKey, boolean includeReservations) {
    String tag = tag(laneKey);
    Map<String, String> meta = sync().hgetall(tag + ":meta");
    if (meta == null || meta.isEmpty()) {
      return Optional.empty();
    }
    long epoch = Long.parseLong(meta.getOrDefault("epoch", "1"));
    long seq = Long.parseLong(meta.getOrDefault("seq", "0"));
    String endHash = meta.getOrDefault("endHash", "GENESIS");
    LaneLifecycleState state = LaneLifecycleState.valueOf(meta.getOrDefault("status", "ACTIVE"));

    Map<String, String> gMap = sync().hgetall(tag + ":stock:general");
    Map<String, String> dMap = sync().hgetall(tag + ":stock:dedicated");
    Map<String, String> hMap = sync().hgetall(tag + ":stock:held");
    Map<String, String> sMap = sync().hgetall(tag + ":stock:sold");
    Map<String, String> xMap = sync().hgetall(tag + ":stock:retired");
    Map<String, String> tMap = sync().hgetall(tag + ":stock:transit");
    Map<String, String> offerCat = sync().hgetall(tag + ":offer_cat");

    Map<UUID, Map<UUID, Integer>> dedicatedByCat = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : dMap.entrySet()) {
      UUID offerId = UUID.fromString(e.getKey());
      String catStr = offerCat.get(e.getKey());
      if (catStr != null) {
        UUID catId = UUID.fromString(catStr);
        dedicatedByCat
            .computeIfAbsent(catId, k -> new LinkedHashMap<>())
            .put(offerId, Integer.parseInt(e.getValue()));
      }
    }

    Map<UUID, CategoryBucket> buckets = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : gMap.entrySet()) {
      UUID catId = UUID.fromString(e.getKey());
      int g = Integer.parseInt(e.getValue());
      Map<UUID, Integer> d = dedicatedByCat.getOrDefault(catId, Map.of());
      int dSum = d.values().stream().mapToInt(Integer::intValue).sum();
      int h = Integer.parseInt(hMap.getOrDefault(e.getKey(), "0"));
      int s = Integer.parseInt(sMap.getOrDefault(e.getKey(), "0"));
      int x = Integer.parseInt(xMap.getOrDefault(e.getKey(), "0"));
      int t = Integer.parseInt(tMap.getOrDefault(e.getKey(), "0"));
      buckets.put(catId, new CategoryBucket(catId, g + dSum + h + s + x + t, g, d, h, s, x, t));
    }

    Map<UUID, OfferPolicy> policies = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync().hgetall(tag + ":policies").entrySet()) {
      policies.put(UUID.fromString(e.getKey()), fromJson(e.getValue(), OfferPolicy.class));
    }

    Map<UUID, Integer> quota = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync().hgetall(tag + ":quota").entrySet()) {
      if (!"UNBOUNDED".equals(e.getValue())) {
        quota.put(UUID.fromString(e.getKey()), Integer.parseInt(e.getValue()));
      }
    }

    Map<String, Integer> allowance = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync().hgetall(tag + ":allowance").entrySet()) {
      allowance.put(e.getKey(), Integer.parseInt(e.getValue()));
    }

    Map<UUID, UUID> guards = new LinkedHashMap<>();
    for (Map.Entry<String, String> e : sync().hgetall(tag + ":guard").entrySet()) {
      guards.put(UUID.fromString(e.getKey()), UUID.fromString(e.getValue()));
    }

    Map<String, String> permits = new LinkedHashMap<>(sync().hgetall(tag + ":permits"));

    Map<UUID, ReservationSnapshot> reservations = new LinkedHashMap<>();
    if (includeReservations) {
      for (Map.Entry<String, String> e : sync().hgetall(tag + ":res_detail").entrySet()) {
        reservations.put(
            UUID.fromString(e.getKey()), fromJson(e.getValue(), ReservationSnapshot.class));
      }
    }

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
            Instant.now()));
  }

  @Override
  public Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId) {
    String json = sync().hget(tag(laneKey) + ":res_detail", reservationId.toString());
    return json == null ? Optional.empty() : Optional.of(fromJson(json, ReservationSnapshot.class));
  }

  @Override
  public Optional<ReservationSnapshot> findOperation(String operationId) {
    String json = sync().get("inv:op:" + operationId);
    return json == null ? Optional.empty() : Optional.of(fromJson(json, ReservationSnapshot.class));
  }

  @Override
  public int configuredLaneCount(UUID performanceId) {
    String raw = sync().get("inv:perf:" + performanceId + ":lanes");
    return raw == null ? 0 : Integer.parseInt(raw);
  }

  @Override
  public void rebuildAndActivateLane(
      LaneStateSnapshot certifiedSnapshot, long newEpoch, Instant now) {
    LaneKey laneKey = certifiedSnapshot.laneKey();
    String tag = tag(laneKey);
    // Wipe old incarnation keys inside same hash-tag slot and install verified new epoch
    sync()
        .del(
            tag + ":meta",
            tag + ":stock:general",
            tag + ":stock:dedicated",
            tag + ":stock:held",
            tag + ":stock:sold",
            tag + ":stock:retired",
            tag + ":stock:transit",
            tag + ":quota",
            tag + ":allowance",
            tag + ":guard",
            tag + ":permits",
            tag + ":idem",
            tag + ":reservations",
            tag + ":res_detail",
            tag + ":policies",
            tag + ":offer_cat",
            tag + ":batches",
            tag + ":ops",
            tag + ":pending");

    for (CategoryBucket b : certifiedSnapshot.categoryBuckets().values()) {
      String catId = b.categoryId().toString();
      sync().hset(tag + ":stock:general", catId, Integer.toString(b.generalAvailable()));
      sync().hset(tag + ":stock:held", catId, Integer.toString(b.held()));
      sync().hset(tag + ":stock:sold", catId, Integer.toString(b.sold()));
      sync().hset(tag + ":stock:retired", catId, Integer.toString(b.retired()));
      sync().hset(tag + ":stock:transit", catId, Integer.toString(b.inTransit()));
      for (Map.Entry<UUID, Integer> d : b.dedicatedAvailableByOffer().entrySet()) {
        sync()
            .hset(tag + ":stock:dedicated", d.getKey().toString(), Integer.toString(d.getValue()));
        sync().hset(tag + ":offer_cat", d.getKey().toString(), catId);
      }
    }
    for (OfferPolicy p : certifiedSnapshot.offerPolicies().values()) {
      sync().hset(tag + ":policies", p.offerId().toString(), toJson(p));
      sync().hset(tag + ":offer_cat", p.offerId().toString(), p.categoryId().toString());
    }
    for (Map.Entry<UUID, Integer> q : certifiedSnapshot.remainingQuotaByOffer().entrySet()) {
      sync().hset(tag + ":quota", q.getKey().toString(), Integer.toString(q.getValue()));
    }
    for (Map.Entry<String, Integer> a : certifiedSnapshot.customerAllowanceUsed().entrySet()) {
      sync().hset(tag + ":allowance", a.getKey(), Integer.toString(a.getValue()));
    }
    for (Map.Entry<UUID, UUID> g : certifiedSnapshot.activeGuardsByCustomer().entrySet()) {
      sync().hset(tag + ":guard", g.getKey().toString(), g.getValue().toString());
    }
    for (Map.Entry<String, String> p : certifiedSnapshot.permitBindings().entrySet()) {
      sync().hset(tag + ":permits", p.getKey(), p.getValue());
    }
    for (ReservationSnapshot res : certifiedSnapshot.reservations().values()) {
      String payload =
          res.reservationId()
              + "|"
              + res.epoch()
              + "|"
              + res.sequence()
              + "|"
              + res.acceptedAt().getEpochSecond()
              + "|"
              + res.checkoutDeadline().getEpochSecond()
              + "|"
              + res.status().name();
      sync().hset(tag + ":reservations", res.reservationId().toString(), payload);
      sync().hset(tag + ":idem", res.idempotencyKey(), res.canonicalFingerprint() + "|" + payload);
      String detail = toJson(res);
      sync().hset(tag + ":res_detail", res.reservationId().toString(), detail);
      sync().set("inv:op:" + res.operationId(), detail);
    }

    sync()
        .hset(
            tag + ":meta",
            Map.of(
                "status",
                LaneLifecycleState.ACTIVE.name(),
                "epoch",
                Long.toString(newEpoch),
                "seq",
                "0",
                "priorHash",
                "GENESIS",
                "endHash",
                "GENESIS",
                "updatedAt",
                Long.toString(now.getEpochSecond())));
    updatePerformanceLaneCount(laneKey);
  }

  @Override
  public void close() {
    StatefulRedisClusterConnection<String, String> conn = connection;
    if (conn != null) {
      conn.close();
    }
    clusterClient.shutdown();
    clientResources.shutdown();
  }

  private List<String> evalBundled(String scriptName, String[] keys, List<String> argv) {
    return evalScript(scriptName, scriptRegistry.script(scriptName), keys, argv);
  }

  private List<String> evalScript(
      String cacheKey, String script, String[] keys, List<String> argv) {
    String[] args = argv.toArray(String[]::new);
    Object rawObj;
    try {
      String sha = scriptShaCache.get(cacheKey);
      if (sha != null) {
        try {
          rawObj = sync().evalsha(sha, ScriptOutputType.MULTI, keys, args);
        } catch (RedisCommandExecutionException ex) {
          if (ex.getMessage() != null && ex.getMessage().contains("NOSCRIPT")) {
            String loadedSha = sync().scriptLoad(script);
            scriptShaCache.put(cacheKey, loadedSha);
            rawObj = sync().evalsha(loadedSha, ScriptOutputType.MULTI, keys, args);
          } else {
            throw ex;
          }
        }
      } else {
        rawObj = sync().eval(script, ScriptOutputType.MULTI, keys, args);
      }
    } catch (RedisCommandExecutionException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.INVALID_REQUEST, "Redis Lua execution failed: " + ex.getMessage());
    }
    List<?> raw = rawObj instanceof List<?> list ? list : List.of(rawObj);
    List<String> result = new ArrayList<>(raw.size());
    for (Object item : raw) {
      result.add(item == null ? "" : item.toString());
    }
    if (result.size() >= 2 && "ERR".equals(result.get(0))) {
      throw mapLuaError(result.get(1));
    }
    return result;
  }

  private static InventoryDomainException mapLuaError(String code) {
    return switch (code) {
      case "LANE_FENCED_OR_STALE_EPOCH", "LANE_NOT_ACTIVE" ->
          new InventoryDomainException(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, code);
      case "IDEMPOTENCY_CONFLICT" ->
          new InventoryDomainException(InventoryErrorCode.IDEMPOTENCY_CONFLICT, code);
      case "SALES_WINDOW_CLOSED" ->
          new InventoryDomainException(InventoryErrorCode.SALES_WINDOW_CLOSED, code);
      case "CHECKOUT_EXCEEDS_CHECKIN_CLOSE" ->
          new InventoryDomainException(InventoryErrorCode.CHECKOUT_EXCEEDS_CHECKIN_CLOSE, code);
      case "UNRESOLVED_RESERVATION_EXISTS" ->
          new InventoryDomainException(InventoryErrorCode.UNRESOLVED_RESERVATION_EXISTS, code);
      case "PERMIT_REQUIRED_OR_INVALID" ->
          new InventoryDomainException(InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, code);
      case "INSUFFICIENT_STOCK" ->
          new InventoryDomainException(InventoryErrorCode.INSUFFICIENT_STOCK, code);
      case "OFFER_CAP_EXCEEDED" ->
          new InventoryDomainException(InventoryErrorCode.OFFER_CAP_EXCEEDED, code);
      case "CUSTOMER_LIMIT_EXCEEDED" ->
          new InventoryDomainException(InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED, code);
      case "EXCLUSIVE_STATE_CONFLICT" ->
          new InventoryDomainException(InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT, code);
      case "RESERVATION_NOT_FOUND" ->
          new InventoryDomainException(InventoryErrorCode.RESERVATION_NOT_FOUND, code);
      case "MISSING_RELEASE_PROOF" ->
          new InventoryDomainException(InventoryErrorCode.MISSING_RELEASE_PROOF, code);
      case "CONSERVATION_VIOLATION" ->
          new InventoryDomainException(InventoryErrorCode.CONSERVATION_VIOLATION, code);
      default -> new InventoryDomainException(InventoryErrorCode.INVALID_REQUEST, code);
    };
  }

  private boolean isCampaignDedicatedActive(String tag, List<ReservationLine> lines) {
    for (ReservationLine line : lines) {
      if (line.sourceType() == InventorySourceType.DEDICATED) {
        String pJson = sync().hget(tag + ":policies", line.offerId().toString());
        if (pJson != null && fromJson(pJson, OfferPolicy.class).active()) {
          return true;
        }
      }
    }
    return false;
  }

  private void updatePerformanceLaneCount(LaneKey laneKey) {
    String key = "inv:perf:" + laneKey.performanceId() + ":lanes";
    String current = sync().get(key);
    int candidate = laneKey.laneId() + 1;
    if (current == null || Integer.parseInt(current) < candidate) {
      sync().set(key, Integer.toString(candidate));
    }
  }

  private MutationBatch buildBatch(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      long seq,
      String priorHash,
      String endHash,
      String payloadHash,
      String operationId,
      MutationType type,
      UUID reservationId,
      String detailJson,
      Instant now) {
    MutationRecord rec =
        new MutationRecord(
            epoch,
            seq,
            operationId,
            type,
            payloadHash,
            priorHash,
            endHash,
            now,
            reservationId,
            detailJson);
    String batchHash =
        hashPort.sha256Hex(laneKey.fifoGroupId() + "|" + epoch + "|" + seq + "|" + endHash);
    return new MutationBatch(
        laneKey,
        epoch,
        ownerInstanceId,
        UUID.randomUUID(),
        seq,
        seq,
        priorHash,
        endHash,
        batchHash,
        List.of(rec));
  }

  private static ReservationSnapshot withStatus(
      ReservationSnapshot snap, ReservationStatus status) {
    return new ReservationSnapshot(
        snap.reservationId(),
        snap.operationId(),
        snap.idempotencyKey(),
        snap.canonicalFingerprint(),
        snap.campaignId(),
        snap.performanceId(),
        snap.customerId(),
        snap.laneId(),
        snap.epoch(),
        snap.sequence(),
        status,
        snap.acceptedAt(),
        snap.checkoutDeadline(),
        snap.lines());
  }

  private static String tag(LaneKey laneKey) {
    return "{perf:" + laneKey.performanceId() + ":lane:" + laneKey.laneId() + "}";
  }

  private static List<RedisURI> parseUris(String csv, String username, String password) {
    List<RedisURI> uris = new ArrayList<>();
    for (String part : csv.split(",")) {
      String trimmed = part.trim();
      if (trimmed.isEmpty()) {
        continue;
      }
      String[] hp = trimmed.split(":");
      String host = hp[0].trim();
      int port = hp.length > 1 ? Integer.parseInt(hp[1].trim()) : 6379;
      RedisURI.Builder builder = RedisURI.builder().withHost(host).withPort(port);
      if (username != null && !username.isBlank() && password != null && !password.isBlank()) {
        builder.withAuthentication(username, password.toCharArray());
      } else if (password != null && !password.isBlank()) {
        builder.withPassword(password.toCharArray());
      }
      uris.add(builder.build());
    }
    return uris;
  }

  private String toJson(Object value) {
    try {
      return objectMapper.writeValueAsString(value);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed serializing Redis payload", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed deserializing Redis payload", ex);
    }
  }
}
