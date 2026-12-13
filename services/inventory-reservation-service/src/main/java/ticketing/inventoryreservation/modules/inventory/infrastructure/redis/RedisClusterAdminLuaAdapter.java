package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.parseStandardReceipt;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.toArray;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * Redis Cluster Lua adapter for administrative capacity, allocation, offer policy, campaign
 * closure, and permit-binding mutations.
 */
final class RedisClusterAdminLuaAdapter {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLuaScriptExecutor scriptExecutor;
  private final RedisLaneCodec codec;
  private final RedisLaneLocalCache localCache;
  private final HashPort hashPort;

  RedisClusterAdminLuaAdapter(
      RedisClusterConnectionManager connectionManager,
      RedisLuaScriptExecutor scriptExecutor,
      RedisLaneCodec codec,
      RedisLaneLocalCache localCache,
      HashPort hashPort) {
    this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager");
    this.scriptExecutor = Objects.requireNonNull(scriptExecutor, "scriptExecutor");
    this.codec = Objects.requireNonNull(codec, "codec");
    this.localCache = Objects.requireNonNull(localCache, "localCache");
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort");
  }

  LaneMutationReceipt initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson = codec.encodeInitCapacityDetail(initialGeneralByCategory);
    String payloadHash = hashPort.sha256Hex("INIT:" + operationId + ":" + detailJson);

    List<String> args = new ArrayList<>(6 + initialGeneralByCategory.size() * 2);
    args.add(Long.toString(epoch));
    args.add(ownerInstanceId);
    args.add(Long.toString(now.toEpochMilli()));
    args.add(operationId);
    args.add(payloadHash);
    args.add(detailJson);
    initialGeneralByCategory.entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            e -> {
              args.add(e.getKey().toString());
              args.add(Integer.toString(e.getValue()));
            });

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.capacity(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    LaneMutationReceipt receipt =
        parseStandardReceipt(
            laneKey, scriptExecutor.execute("initialize_capacity.lua", keys, toArray(args)));
    localCache.updatePerformanceLaneCount(laneKey.performanceId(), laneKey.laneId() + 1);
    return receipt;
  }

  LaneMutationReceipt prepareDedicatedAllocation(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson =
        codec.encodePrepareAllocationDetail(categoryId, offerId, dedicatedDelta, quantityCap);
    String payloadHash = hashPort.sha256Hex("PREP:" + operationId + ":" + detailJson);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.offerCat(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag),
      RedisLaneKeySpace.allocTarget(tag),
      RedisLaneKeySpace.quotaTarget(tag)
    };
    List<String> res =
        scriptExecutor.execute(
            "prepare_allocation.lua",
            keys,
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            operationId,
            categoryId.toString(),
            offerId.toString(),
            Integer.toString(dedicatedDelta),
            quantityCap == null ? "" : Integer.toString(quantityCap),
            payloadHash,
            detailJson);
    return parseStandardReceipt(laneKey, res);
  }

  LaneMutationReceipt activateOfferPolicy(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String policyJson = codec.encodeActivatePolicyDetail(policy);
    String payloadHash = hashPort.sha256Hex("ACT:" + operationId + ":" + policyJson);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.policies(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.offerCat(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag),
      RedisLaneKeySpace.quotaTarget(tag)
    };
    List<String> res =
        scriptExecutor.execute(
            "activate_policy.lua",
            keys,
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            operationId,
            policy.offerId().toString(),
            policy.categoryId().toString(),
            policyJson,
            policy.quantityCap() == null ? "" : Integer.toString(policy.quantityCap()),
            payloadHash,
            policyJson);
    LaneMutationReceipt receipt = parseStandardReceipt(laneKey, res);
    localCache.putPolicy(laneKey, epoch, policy);
    return receipt;
  }

  LaneMutationReceipt closeCampaign(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson = codec.encodeCloseCampaignDetail(campaignId);
    String payloadHash = hashPort.sha256Hex("CLOSE:" + operationId + ":" + campaignId);

    Map<String, String> allPolicies =
        connectionManager.sync().hgetall(RedisLaneKeySpace.policies(tag));
    List<OfferPolicy> matching = new ArrayList<>();
    for (String pJson : allPolicies.values()) {
      OfferPolicy p = codec.fromJson(pJson, OfferPolicy.class);
      if (p.campaignId().equals(campaignId)) {
        matching.add(p);
      }
    }
    matching.sort(Comparator.comparing(OfferPolicy::offerId));

    List<String> args = new ArrayList<>(7 + matching.size() * 3);
    args.add(Long.toString(epoch));
    args.add(ownerInstanceId);
    args.add(Long.toString(now.toEpochMilli()));
    args.add(operationId);
    args.add(campaignId.toString());
    args.add(payloadHash);
    args.add(detailJson);
    for (OfferPolicy p : matching) {
      args.add(p.offerId().toString());
      args.add(p.categoryId().toString());
      args.add(codec.toJson(p.deactivated()));
    }

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.policies(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    LaneMutationReceipt receipt =
        parseStandardReceipt(
            laneKey, scriptExecutor.execute("close_campaign.lua", keys, toArray(args)));
    for (OfferPolicy p : matching) {
      localCache.putPolicy(laneKey, epoch, p.deactivated());
    }
    return receipt;
  }

  LaneMutationReceipt executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      Instant now) {
    return executeManageGrantBinding(
        laneKey, epoch, ownerInstanceId, operationId, revoke, bindingKey, null, null, null, now);
  }

  LaneMutationReceipt executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      UUID customerId,
      UUID campaignId,
      Instant expiresAt,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson =
        codec.encodeBindingDetail(bindingKey, revoke, customerId, campaignId, expiresAt);
    String bindingValue =
        RedisLaneCodec.encodePermitBindingValue(customerId, campaignId, expiresAt);
    String payloadHash =
        hashPort.sha256Hex(
            "BIND:" + operationId + ":" + revoke + ":" + bindingKey + ":" + bindingValue);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.permits(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    List<String> res =
        scriptExecutor.execute(
            "lane_control_and_binding.lua",
            keys,
            revoke ? "REVOKE_BINDING" : "INSTALL_BINDING",
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            operationId,
            bindingKey,
            payloadHash,
            detailJson,
            bindingValue);
    return parseStandardReceipt(laneKey, res);
  }
}
