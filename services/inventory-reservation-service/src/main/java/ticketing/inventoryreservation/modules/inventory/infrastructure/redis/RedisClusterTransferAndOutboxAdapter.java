package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.checkLuaError;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.parseStandardReceipt;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

/**
 * Redis Cluster Lua adapter for cross-lane escrow transfers, lane fencing, and transactional outbox
 * range reads / contiguous-prefix acknowledgements.
 */
final class RedisClusterTransferAndOutboxAdapter {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLuaScriptExecutor scriptExecutor;
  private final RedisLaneCodec codec;
  private final RedisLaneLocalCache localCache;
  private final HashPort hashPort;
  private final AtomicLong ackedReadCalls = new AtomicLong();
  private final AtomicLong outboxLenCalls = new AtomicLong();
  private final AtomicLong outboxRangeCalls = new AtomicLong();

  RedisClusterTransferAndOutboxAdapter(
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

  LaneMutationReceipt executeTransferSourceDebit(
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
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson =
        codec.encodeTransferDetail(
            transferId, categoryId, offerId, sourceType, quantity, quotaQuantity, null);
    String payloadHash = hashPort.sha256Hex("XFER_DEBIT:" + transferId + ":" + detailJson);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.transit(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    return parseStandardReceipt(
        laneKey,
        scriptExecutor.execute(
            "transfer_source_debit.lua",
            keys,
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            transferId.toString(),
            categoryId.toString(),
            offerId == null ? "" : offerId.toString(),
            sourceType.name(),
            Integer.toString(quantity),
            Integer.toString(quotaQuantity),
            payloadHash,
            detailJson));
  }

  LaneMutationReceipt executeTransferDestinationCredit(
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
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson =
        codec.encodeTransferDetail(
            transferId, categoryId, offerId, sourceType, quantity, quotaQuantity, sourceDebitProof);
    String payloadHash = hashPort.sha256Hex("XFER_CREDIT:" + transferId + ":" + detailJson);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.capacity(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.offerCat(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    return parseStandardReceipt(
        laneKey,
        scriptExecutor.execute(
            "transfer_destination_credit.lua",
            keys,
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            transferId.toString(),
            sourceDebitProof == null ? "" : sourceDebitProof,
            categoryId.toString(),
            offerId == null ? "" : offerId.toString(),
            sourceType.name(),
            Integer.toString(quantity),
            Integer.toString(quotaQuantity),
            payloadHash,
            detailJson));
  }

  LaneMutationReceipt executeCompleteTransferInTransit(
      LaneKey sourceLaneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      int quantity,
      Instant now) {
    connectionManager.verifyPrimaryPinned(sourceLaneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(sourceLaneKey);
    String detailJson =
        codec.encodeTransferDetail(transferId, categoryId, null, null, quantity, 0, null);
    String payloadHash = hashPort.sha256Hex("XFER_COMPLETE:" + transferId + ":" + detailJson);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.capacity(tag),
      RedisLaneKeySpace.transit(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    return parseStandardReceipt(
        sourceLaneKey,
        scriptExecutor.execute(
            "complete_transfer_in_transit.lua",
            keys,
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            transferId.toString(),
            categoryId.toString(),
            Integer.toString(quantity),
            payloadHash,
            detailJson));
  }

  void fenceLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    executeControlAction(laneKey, expectedEpoch, now, "FENCE_LANE");
  }

  void cancelLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    executeControlAction(laneKey, expectedEpoch, now, "CANCEL_PERFORMANCE");
  }

  private void executeControlAction(
      LaneKey laneKey, long expectedEpoch, Instant now, String action) {
    String tag = RedisLaneKeySpace.hashTag(laneKey);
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
            action,
            Long.toString(expectedEpoch),
            "",
            Long.toString(now.toEpochMilli()),
            "",
            "",
            "",
            "{}");
    checkLuaError(res);
    localCache.invalidateLane(laneKey);
    connectionManager.unpinLane(laneKey);
  }

  long readAckedSequence(LaneKey laneKey, long expectedEpoch) {
    ackedReadCalls.incrementAndGet();
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    List<String> vals =
        connectionManager.sync().hmget(RedisLaneKeySpace.meta(tag), "epoch", "ackedSeq").stream()
            .map(kv -> kv.hasValue() ? kv.getValue() : null)
            .toList();
    if (vals.size() < 2 || vals.get(0) == null) {
      return 0L;
    }
    long curEpoch = Long.parseLong(vals.get(0));
    if (curEpoch != expectedEpoch) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Epoch mismatch reading ackedSeq on lane " + laneKey.fifoGroupId());
    }
    return vals.get(1) == null ? 0L : Long.parseLong(vals.get(1));
  }

  long pendingOutboxCount(LaneKey laneKey) {
    outboxLenCalls.incrementAndGet();
    Long len =
        connectionManager.sync().hlen(RedisLaneKeySpace.outbox(RedisLaneKeySpace.hashTag(laneKey)));
    return len == null ? 0L : len;
  }

  List<OutboxPublishRecord> readPendingOutboxRange(
      LaneKey laneKey, long expectedEpoch, long fromSeq, int maxCount) {
    if (maxCount <= 0 || fromSeq < 1) {
      return List.of();
    }
    outboxRangeCalls.incrementAndGet();
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String[] fields = new String[maxCount];
    for (int i = 0; i < maxCount; i++) {
      fields[i] = Long.toString(fromSeq + i);
    }
    var values = connectionManager.sync().hmget(RedisLaneKeySpace.outbox(tag), fields);
    List<OutboxPublishRecord> records = new ArrayList<>(maxCount);
    for (var kv : values) {
      if (!kv.hasValue() || kv.getValue() == null) {
        break;
      }
      OutboxPublishRecord rec = codec.decodeOutboxRecord(laneKey, kv.getValue());
      if (rec.epoch() != expectedEpoch) {
        break;
      }
      records.add(rec);
    }
    return List.copyOf(records);
  }

  boolean acknowledgeOutboxPrefix(
      LaneKey laneKey,
      long expectedEpoch,
      String expectedOwnerInstanceId,
      long fromSeq,
      long toSeq,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, expectedEpoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.outbox(tag),
      RedisLaneKeySpace.reservations(tag),
      RedisLaneKeySpace.resDetail(tag),
      RedisLaneKeySpace.seqRes(tag)
    };
    List<String> res =
        scriptExecutor.execute(
            "ack_outbox_prefix.lua",
            keys,
            Long.toString(expectedEpoch),
            expectedOwnerInstanceId,
            Long.toString(fromSeq),
            Long.toString(toSeq),
            Long.toString(now.toEpochMilli()));
    return !res.isEmpty() && "OK".equals(res.get(0));
  }

  long totalNonLuaRedisCalls() {
    return ackedReadCalls.get() + outboxLenCalls.get() + outboxRangeCalls.get();
  }
}
