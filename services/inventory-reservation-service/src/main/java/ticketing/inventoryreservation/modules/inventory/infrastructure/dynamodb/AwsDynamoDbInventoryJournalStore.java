package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * Production AWS SDK v2 DynamoDB adapter implementing ADR-01/ADR-02 durable epoch control plane,
 * contiguous ordered journal, reservation/operation store, poison staging, and integration outbox
 * across the six provisioned tables ({@code inventory_lane_control}, {@code
 * inventory_lane_journal}, {@code inventory_reservations}, {@code inventory_operations}, {@code
 * inventory_outbox}, {@code inventory_poison_staging}).
 */
public final class AwsDynamoDbInventoryJournalStore implements InventoryJournalStorePort {
  private static final String TBL_CONTROL = "inventory_lane_control";
  private static final String TBL_JOURNAL = "inventory_lane_journal";
  private static final String TBL_RESERVATIONS = "inventory_reservations";
  private static final String TBL_OPERATIONS = "inventory_operations";
  private static final String TBL_OUTBOX = "inventory_outbox";
  private static final String TBL_POISON = "inventory_poison_staging";

  private static final long LEASE_CACHE_TTL_NANOS = 250_000_000L;

  private final DynamoDbClient dynamoDb;
  private final ObjectMapper objectMapper;
  private final ConcurrentHashMap<LaneKey, CachedLease> leaseCache = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<UUID, OutboxEventRecord> pendingOutbox =
      new ConcurrentHashMap<>();
  private final AtomicBoolean outboxBootstrapped = new AtomicBoolean(false);

  private record CachedLease(Optional<LaneLease> lease, long fetchedNanos) {}

  public AwsDynamoDbInventoryJournalStore(DynamoDbClient dynamoDb, ObjectMapper objectMapper) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");
  }

  @Override
  public synchronized LaneLease acquireOrGetActiveLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds) {
    Optional<LaneLease> existing = loadLeaseUncached(laneKey);
    if (existing.isPresent() && existing.get().isValidAt(now)) {
      cacheLease(laneKey, existing);
      return existing.get();
    }
    long nextEpoch = existing.map(l -> l.epoch() + 1L).orElse(1L);
    LaneLease fresh =
        new LaneLease(
            laneKey,
            nextEpoch,
            ownerInstanceId,
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds));
    putControlRecord(
        leaseControlKey(laneKey), toJson(fresh), existing.map(LaneLease::epoch).orElse(0L));
    cacheLease(laneKey, Optional.of(fresh));
    return fresh;
  }

  @Override
  public Optional<LaneLease> findLease(LaneKey laneKey) {
    long nowNanos = System.nanoTime();
    CachedLease cached = leaseCache.get(laneKey);
    if (cached != null && (nowNanos - cached.fetchedNanos()) < LEASE_CACHE_TTL_NANOS) {
      return cached.lease();
    }
    Optional<LaneLease> loaded = loadLeaseUncached(laneKey);
    cacheLease(laneKey, loaded);
    return loaded;
  }

  private Optional<LaneLease> loadLeaseUncached(LaneKey laneKey) {
    return getControlJson(leaseControlKey(laneKey)).map(j -> fromJson(j, LaneLease.class));
  }

  private void cacheLease(LaneKey laneKey, Optional<LaneLease> lease) {
    leaseCache.put(laneKey, new CachedLease(lease, System.nanoTime()));
  }

  /**
   * ADR-01 Single-Writer Heartbeat: extends {@code leaseNotAfter} for ACTIVE lanes owned by {@code
   * ownerInstanceId}. Never extends FENCING, SEALING, REBUILDING, VERIFYING, or QUARANTINED lanes.
   */
  public synchronized int renewOwnedActiveLeases(
      String ownerInstanceId, Instant now, int leaseSeconds) {
    int renewed = 0;
    for (LaneKey laneKey : List.copyOf(leaseCache.keySet())) {
      Optional<LaneLease> currentOpt = loadLeaseUncached(laneKey);
      if (currentOpt.isEmpty()) {
        cacheLease(laneKey, Optional.empty());
        continue;
      }
      LaneLease cur = currentOpt.get();
      if (cur.state() == LaneLifecycleState.ACTIVE
          && ownerInstanceId.equals(cur.ownerInstanceId())) {
        LaneLease extended =
            new LaneLease(
                cur.laneKey(),
                cur.epoch(),
                cur.ownerInstanceId(),
                LaneLifecycleState.ACTIVE,
                now.plusSeconds(leaseSeconds));
        putControlUnconditional(leaseControlKey(laneKey), toJson(extended), cur.epoch());
        cacheLease(laneKey, Optional.of(extended));
        renewed++;
      } else {
        cacheLease(laneKey, currentOpt);
      }
    }
    return renewed;
  }

  @Override
  public synchronized boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now) {
    Optional<LaneLease> existing = loadLeaseUncached(laneKey);
    if (existing.isEmpty()
        || existing.get().epoch() != expectedEpoch
        || existing.get().state() != expectedCurrentState) {
      cacheLease(laneKey, existing);
      return false;
    }
    LaneLease cur = existing.get();
    LaneLease updated =
        new LaneLease(
            cur.laneKey(), cur.epoch(), cur.ownerInstanceId(), nextState, cur.leaseNotAfter());
    putControlUnconditional(leaseControlKey(laneKey), toJson(updated), cur.epoch());
    cacheLease(laneKey, Optional.of(updated));
    return true;
  }

  @Override
  public synchronized LaneLease activateNewEpochLease(
      LaneKey laneKey, long oldEpoch, String newOwnerInstanceId, Instant now, int leaseSeconds) {
    Optional<LaneLease> existing = loadLeaseUncached(laneKey);
    if (existing.isEmpty() || existing.get().epoch() != oldEpoch) {
      throw new IllegalStateException("Conditional epoch transition failed for " + laneKey);
    }
    LaneLease next =
        new LaneLease(
            laneKey,
            oldEpoch + 1L,
            newOwnerInstanceId,
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds));
    putControlRecord(leaseControlKey(laneKey), toJson(next), oldEpoch);
    cacheLease(laneKey, Optional.of(next));
    return next;
  }

  @Override
  public void saveCertifiedSnapshot(LaneStateSnapshot snapshot) {
    // Strip unbounded historical reservation map so the DynamoDB control item stays compact (<10KB)
    // and never approaches the 400KB item size limit; reservations are stored individually in
    // inventory_reservations and re-hydrated on recovery.
    LaneStateSnapshot compact =
        snapshot.reservations().isEmpty()
            ? snapshot
            : new LaneStateSnapshot(
                snapshot.laneKey(),
                snapshot.epoch(),
                snapshot.sequence(),
                snapshot.endHash(),
                snapshot.state(),
                snapshot.categoryBuckets(),
                snapshot.offerPolicies(),
                snapshot.remainingQuotaByOffer(),
                snapshot.customerAllowanceUsed(),
                snapshot.activeGuardsByCustomer(),
                snapshot.permitBindings(),
                Map.of(),
                snapshot.capturedAt());
    putControlUnconditional(
        snapshotControlKey(compact.laneKey()), toJson(compact), compact.epoch());
  }

  @Override
  public Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey) {
    return getControlJson(snapshotControlKey(laneKey))
        .map(j -> fromJson(j, LaneStateSnapshot.class))
        .map(
            snap -> {
              if (!snap.reservations().isEmpty()) {
                return snap;
              }
              Map<UUID, ReservationSnapshot> hydrated = new LinkedHashMap<>();
              for (ReservationSnapshot res :
                  enumeratePerformanceReservations(laneKey.performanceId())) {
                if (res.laneId() == laneKey.laneId()) {
                  hydrated.put(res.reservationId(), res);
                }
              }
              return new LaneStateSnapshot(
                  snap.laneKey(),
                  snap.epoch(),
                  snap.sequence(),
                  snap.endHash(),
                  snap.state(),
                  snap.categoryBuckets(),
                  snap.offerPolicies(),
                  snap.remainingQuotaByOffer(),
                  snap.customerAllowanceUsed(),
                  snap.activeGuardsByCustomer(),
                  snap.permitBindings(),
                  hydrated,
                  snap.capturedAt());
            });
  }

  @Override
  public synchronized JournalCheckpoint getOrInitCheckpoint(
      LaneKey laneKey, long epoch, Instant now) {
    String key = checkpointControlKey(laneKey, epoch);
    Optional<String> existing = getControlJson(key);
    if (existing.isPresent()) {
      return fromJson(existing.get(), JournalCheckpoint.class);
    }
    JournalCheckpoint fresh =
        new JournalCheckpoint(laneKey, epoch, 0L, "GENESIS", false, null, now);
    putControlUnconditional(key, toJson(fresh), epoch);
    return fresh;
  }

  @Override
  public synchronized String applyOrderedBatch(
      MutationBatch batch, LaneStateSnapshot latestSnapshotIfAvailable, Instant now) {
    JournalCheckpoint cp = getOrInitCheckpoint(batch.laneKey(), batch.epoch(), now);
    String epochSeq = formatEpochSeq(batch.epoch(), batch.fromSeq(), batch.toSeq());

    if (batch.toSeq() <= cp.lastAppliedSeq()
        || journalItemExists(batch.laneKey().fifoGroupId(), epochSeq)) {
      return "DUPLICATE";
    }
    if (cp.sealed()) {
      return "STALE_POST_SEAL_REJECTED";
    }
    if (batch.fromSeq() != cp.lastAppliedSeq() + 1L) {
      return "GAP_DETECTED";
    }
    if (!cp.lastAppliedHash().equals(batch.priorHash())) {
      return "HASH_MISMATCH";
    }

    // 1. Append immutable batch into inventory_lane_journal with conditional uniqueness
    Map<String, AttributeValue> journalItem = new LinkedHashMap<>();
    journalItem.put("lane_key", s(batch.laneKey().fifoGroupId()));
    journalItem.put("epoch_seq", s(epochSeq));
    journalItem.put("epoch", n(batch.epoch()));
    journalItem.put("from_seq", n(batch.fromSeq()));
    journalItem.put("to_seq", n(batch.toSeq()));
    journalItem.put("end_hash", s(batch.endHash()));
    journalItem.put("payload_json", s(toJson(batch)));
    journalItem.put("applied_at", s(now.toString()));
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_JOURNAL)
              .item(journalItem)
              .conditionExpression("attribute_not_exists(epoch_seq)")
              .build());
    } catch (ConditionalCheckFailedException ex) {
      return "DUPLICATE";
    }

    // 2. Advance durable checkpoint
    JournalCheckpoint nextCp =
        new JournalCheckpoint(
            batch.laneKey(), batch.epoch(), batch.toSeq(), batch.endHash(), false, null, now);
    putControlUnconditional(
        checkpointControlKey(batch.laneKey(), batch.epoch()), toJson(nextCp), batch.epoch());

    // 3. Persist compact certified snapshot & O(1) mutated reservation/operation projections
    if (latestSnapshotIfAvailable != null) {
      saveCertifiedSnapshot(latestSnapshotIfAvailable);
    }
    for (MutationRecord rec : batch.records()) {
      if (rec.reservationId() != null) {
        ReservationSnapshot mutated = null;
        if (latestSnapshotIfAvailable != null) {
          mutated = latestSnapshotIfAvailable.reservations().get(rec.reservationId());
        }
        if (mutated == null && isReservationSnapshotDetail(rec.mutationType())) {
          mutated = fromJson(rec.detailJson(), ReservationSnapshot.class);
        }
        if (mutated != null) {
          saveReservationAndOperation(mutated);
        }
      }
    }

    // 4. Emit durable integration outbox ONLY after journal persistence
    for (MutationRecord rec : batch.records()) {
      String eventType = mapOutboxEventType(rec.mutationType());
      if (eventType != null && rec.reservationId() != null) {
        OutboxEventRecord outboxRecord =
            new OutboxEventRecord(
                UUID.randomUUID(),
                "ticketing.inventory.events.v1",
                batch.laneKey().fifoGroupId(),
                eventType,
                rec.reservationId(),
                rec.epoch(),
                rec.sequence(),
                rec.detailJson(),
                now);
        putOutboxRecord(outboxRecord, false);
      }
    }
    return "APPLIED";
  }

  @Override
  public synchronized JournalCheckpoint applySeal(SealMarker seal, Instant now) {
    JournalCheckpoint cp = getOrInitCheckpoint(seal.laneKey(), seal.oldEpoch(), now);
    if (cp.sealed()) {
      return cp;
    }
    JournalCheckpoint sealed =
        new JournalCheckpoint(
            cp.laneKey(),
            cp.epoch(),
            cp.lastAppliedSeq(),
            cp.lastAppliedHash(),
            true,
            cp.lastAppliedSeq(),
            now);
    putControlUnconditional(
        checkpointControlKey(seal.laneKey(), seal.oldEpoch()), toJson(sealed), seal.oldEpoch());
    return sealed;
  }

  @Override
  public void stagePoisonMessage(PoisonRecord poison) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(poison.laneKey().fifoGroupId()));
    item.put("staged_key", s(poison.stagedAt().toString() + "#" + poison.poisonId()));
    item.put("payload_json", s(toJson(poison)));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_POISON).item(item).build());
  }

  @Override
  public List<PoisonRecord> listPoisonMessages(LaneKey laneKey) {
    QueryResponse resp =
        dynamoDb.query(
            QueryRequest.builder()
                .tableName(TBL_POISON)
                .keyConditionExpression("lane_key = :lk")
                .expressionAttributeValues(Map.of(":lk", s(laneKey.fifoGroupId())))
                .build());
    List<PoisonRecord> list = new ArrayList<>();
    for (Map<String, AttributeValue> item : resp.items()) {
      list.add(fromJson(item.get("payload_json").s(), PoisonRecord.class));
    }
    return List.copyOf(list);
  }

  @Override
  public List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch) {
    String prefix = String.format("e%010d#", epoch);
    QueryResponse resp =
        dynamoDb.query(
            QueryRequest.builder()
                .tableName(TBL_JOURNAL)
                .keyConditionExpression("lane_key = :lk AND begins_with(epoch_seq, :pref)")
                .expressionAttributeValues(
                    Map.of(":lk", s(laneKey.fifoGroupId()), ":pref", s(prefix)))
                .build());
    List<MutationBatch> batches = new ArrayList<>();
    for (Map<String, AttributeValue> item : resp.items()) {
      batches.add(fromJson(item.get("payload_json").s(), MutationBatch.class));
    }
    batches.sort(Comparator.comparingLong(MutationBatch::fromSeq));
    return List.copyOf(batches);
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_RESERVATIONS)
                .key(
                    Map.of("reservation_id", s(reservationId.toString()), "item_key", s("SUMMARY")))
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), ReservationSnapshot.class));
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledOperation(String operationId) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_OPERATIONS)
                .key(Map.of("operation_key", s(operationId)))
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), ReservationSnapshot.class));
  }

  @Override
  public List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId) {
    List<ReservationSnapshot> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req =
          ScanRequest.builder()
              .tableName(TBL_RESERVATIONS)
              .filterExpression("item_key = :ik AND performance_id = :pid")
              .expressionAttributeValues(
                  Map.of(":ik", s("SUMMARY"), ":pid", s(performanceId.toString())));
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      ScanResponse resp = dynamoDb.scan(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        list.add(fromJson(item.get("payload_json").s(), ReservationSnapshot.class));
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    list.sort(Comparator.comparing(ReservationSnapshot::acceptedAt));
    return List.copyOf(list);
  }

  @Override
  public List<OutboxEventRecord> listOutboxEvents() {
    List<OutboxEventRecord> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req = ScanRequest.builder().tableName(TBL_OUTBOX);
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      ScanResponse resp = dynamoDb.scan(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        list.add(fromJson(item.get("payload_json").s(), OutboxEventRecord.class));
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    list.sort(Comparator.comparing(OutboxEventRecord::occurredAt));
    return List.copyOf(list);
  }

  public List<OutboxEventRecord> listUnpublishedOutboxEvents(int limit) {
    if (outboxBootstrapped.compareAndSet(false, true)) {
      bootstrapPendingOutboxFromDynamo();
    }
    if (pendingOutbox.isEmpty()) {
      return List.of();
    }
    List<OutboxEventRecord> list = new ArrayList<>(pendingOutbox.values());
    list.sort(Comparator.comparing(OutboxEventRecord::occurredAt));
    int cap = Math.max(1, limit);
    return list.size() <= cap ? List.copyOf(list) : List.copyOf(list.subList(0, cap));
  }

  private void bootstrapPendingOutboxFromDynamo() {
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req =
          ScanRequest.builder()
              .tableName(TBL_OUTBOX)
              .filterExpression("published_flag = :p")
              .expressionAttributeValues(Map.of(":p", s("NO")));
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      ScanResponse resp = dynamoDb.scan(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        OutboxEventRecord rec = fromJson(item.get("payload_json").s(), OutboxEventRecord.class);
        pendingOutbox.putIfAbsent(rec.eventId(), rec);
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
  }

  public void markOutboxPublished(OutboxEventRecord record) {
    putOutboxRecord(record, true);
    pendingOutbox.remove(record.eventId());
  }

  private static boolean isReservationSnapshotDetail(MutationType type) {
    return type == MutationType.RESERVE
        || type == MutationType.COMMIT
        || type == MutationType.RELEASE
        || type == MutationType.RESTORE
        || type == MutationType.RETIRE;
  }

  @Override
  public void saveTransfer(EscrowTransfer transfer) {
    putControlUnconditional("TRANSFER#" + transfer.transferId(), toJson(transfer), 1L);
  }

  @Override
  public Optional<EscrowTransfer> findTransfer(UUID transferId) {
    return getControlJson("TRANSFER#" + transferId).map(j -> fromJson(j, EscrowTransfer.class));
  }

  private void saveReservationAndOperation(ReservationSnapshot res) {
    String json = toJson(res);
    Map<String, AttributeValue> resItem = new LinkedHashMap<>();
    resItem.put("reservation_id", s(res.reservationId().toString()));
    resItem.put("item_key", s("SUMMARY"));
    resItem.put("performance_id", s(res.performanceId().toString()));
    resItem.put("payload_json", s(json));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_RESERVATIONS).item(resItem).build());

    Map<String, AttributeValue> opItem = new LinkedHashMap<>();
    opItem.put("operation_key", s(res.operationId()));
    opItem.put("reservation_id", s(res.reservationId().toString()));
    opItem.put("payload_json", s(json));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_OPERATIONS).item(opItem).build());
  }

  private void putOutboxRecord(OutboxEventRecord rec, boolean published) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("outbox_id", s(rec.eventId().toString()));
    item.put("published_flag", s(published ? "YES" : "NO"));
    item.put("payload_json", s(toJson(rec)));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_OUTBOX).item(item).build());
    if (!published) {
      pendingOutbox.put(rec.eventId(), rec);
    }
  }

  private boolean journalItemExists(String laneKey, String epochSeq) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_JOURNAL)
                .key(Map.of("lane_key", s(laneKey), "epoch_seq", s(epochSeq)))
                .build());
    return resp.hasItem();
  }

  private void putControlRecord(String key, String json, long expectedPriorEpoch) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(key));
    item.put("epoch", n(expectedPriorEpoch + 1L));
    item.put("payload_json", s(json));
    if (expectedPriorEpoch == 0L) {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(item)
              .conditionExpression("attribute_not_exists(lane_key)")
              .build());
    } else {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(item)
              .conditionExpression("epoch = :oldEpoch")
              .expressionAttributeValues(Map.of(":oldEpoch", n(expectedPriorEpoch)))
              .build());
    }
  }

  private void putControlUnconditional(String key, String json, long epoch) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(key));
    item.put("epoch", n(epoch));
    item.put("payload_json", s(json));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_CONTROL).item(item).build());
  }

  private Optional<String> getControlJson(String key) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s(key)))
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(resp.item().get("payload_json").s());
  }

  private static String mapOutboxEventType(MutationType type) {
    if (type == MutationType.RESERVE) {
      return "ReservationAccepted";
    }
    if (type == MutationType.COMMIT) {
      return "ReservationCommitted";
    }
    if (type == MutationType.RELEASE) {
      return "ReservationReleased";
    }
    return null;
  }

  private static String leaseControlKey(LaneKey key) {
    return "LEASE#" + key.fifoGroupId();
  }

  private static String snapshotControlKey(LaneKey key) {
    return "SNAPSHOT#" + key.fifoGroupId();
  }

  private static String checkpointControlKey(LaneKey key, long epoch) {
    return "CP#" + key.fifoGroupId() + "#e" + epoch;
  }

  private static String formatEpochSeq(long epoch, long fromSeq, long toSeq) {
    return String.format("e%010d#s%012d-%012d", epoch, fromSeq, toSeq);
  }

  private static AttributeValue s(String val) {
    return AttributeValue.builder().s(val).build();
  }

  private static AttributeValue n(long val) {
    return AttributeValue.builder().n(Long.toString(val)).build();
  }

  private String toJson(Object value) {
    try {
      return objectMapper.writeValueAsString(value);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed serializing DynamoDB record", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException(
          "Failed deserializing DynamoDB record as " + type.getSimpleName(), ex);
    }
  }
}
