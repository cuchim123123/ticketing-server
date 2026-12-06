package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import static ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalItemCodec.TBL_CONTROL;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalItemCodec.TBL_JOURNAL;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalItemCodec.checkpointControlKey;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalItemCodec.formatEpochSeq;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalItemCodec.n;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.DynamoDbJournalItemCodec.s;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalApplyOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;

/**
 * Atomic DynamoDB {@code TransactWriteItems} journal applier with zero global JVM synchronization,
 * payload-aware deduplication, strongly consistent reads, and atomic conditional checkpointing.
 */
public final class DynamoDbJournalTransactionApplier {
  private final DynamoDbClient dynamoDb;
  private final MutationChainVerifier chainVerifier;
  private final DynamoDbJournalItemCodec codec;
  private final AtomicLong dynamoTransactions = new AtomicLong();
  private final AtomicLong totalAppliedRecords = new AtomicLong();
  private final AtomicLong totalTxLatencyNanos = new AtomicLong();
  private final AtomicLong totalReadCalls = new AtomicLong();

  public DynamoDbJournalTransactionApplier(
      DynamoDbClient dynamoDb, HashPort hashPort, ObjectMapper objectMapper) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.chainVerifier = new MutationChainVerifier(Objects.requireNonNull(hashPort, "hashPort"));
    this.codec = new DynamoDbJournalItemCodec(Objects.requireNonNull(objectMapper, "objectMapper"));
  }

  public static UUID deterministicOutboxEventId(
      LaneKey laneKey, long epoch, long sequence, String eventType) {
    return DynamoDbJournalItemCodec.deterministicOutboxEventId(laneKey, epoch, sequence, eventType);
  }

  public JournalCheckpoint getOrInitCheckpoint(LaneKey laneKey, long epoch, Instant now) {
    Optional<JournalCheckpoint> existing = findCheckpointFresh(laneKey, epoch);
    if (existing.isPresent()) {
      return existing.get();
    }
    JournalCheckpoint fresh =
        new JournalCheckpoint(laneKey, epoch, 0L, "GENESIS", false, null, now);
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(codec.toCheckpointItem(fresh))
              .conditionExpression("attribute_not_exists(lane_key)")
              .build());
      return fresh;
    } catch (ConditionalCheckFailedException ex) {
      return findCheckpointFresh(laneKey, epoch).orElse(fresh);
    }
  }

  public JournalApplyOutcome applyOrderedBatch(MutationBatch batch, Instant now) {
    if (!chainVerifier.isBatchIntegrityValid(batch)) {
      return JournalApplyOutcome.CORRUPT_BATCH;
    }

    long expectedPrevSeq = batch.fromSeq() - 1L;
    String expectedPrevHash = batch.priorHash();
    boolean allowGenesisInsert = expectedPrevSeq == 0L && "GENESIS".equals(expectedPrevHash);
    if (expectedPrevSeq == 0L && !"GENESIS".equals(expectedPrevHash)) {
      return JournalApplyOutcome.HASH_MISMATCH;
    }

    // Optimistically execute atomic conditional TransactWriteItems without a pre-flight GetItem
    // RTT. DynamoDB enforces last_applied_seq, last_applied_hash, and sealed_flag server-side;
    // only on cancellation (duplicate, partial overlap, gap, hash mismatch, or post-seal) do we
    // perform strongly consistent checkpoint reads to classify or extract an uncommitted suffix.
    List<TransactWriteItem> txItems =
        codec.buildBatchTransactionItems(
            batch, allowGenesisInsert, expectedPrevSeq, expectedPrevHash, now);
    try {
      executeTransaction(txItems, batch.records().size());
      return JournalApplyOutcome.APPLIED;
    } catch (TransactionCanceledException ex) {
      return handleCanceledTransaction(batch, now, ex);
    }
  }

  public JournalCheckpoint applySeal(SealMarker seal, Instant now) {
    for (int attempt = 0; attempt < 5; attempt++) {
      JournalCheckpoint cp = findCheckpointFresh(seal.laneKey(), seal.oldEpoch()).orElse(null);
      if (cp != null && cp.sealed()) {
        return cp;
      }
      long lastSeq = cp == null ? 0L : cp.lastAppliedSeq();
      String lastHash = cp == null ? "GENESIS" : cp.lastAppliedHash();
      JournalCheckpoint sealed =
          new JournalCheckpoint(
              seal.laneKey(), seal.oldEpoch(), lastSeq, lastHash, true, lastSeq, now);
      PutItemRequest.Builder req =
          PutItemRequest.builder().tableName(TBL_CONTROL).item(codec.toCheckpointItem(sealed));
      if (cp == null) {
        req.conditionExpression("attribute_not_exists(lane_key)");
      } else {
        req.conditionExpression(
                "last_applied_seq = :seq AND last_applied_hash = :hash AND sealed_flag = :no")
            .expressionAttributeValues(
                Map.of(":seq", n(lastSeq), ":hash", s(lastHash), ":no", s("NO")));
      }
      try {
        dynamoDb.putItem(req.build());
        return sealed;
      } catch (ConditionalCheckFailedException ex) {
        continue;
      }
    }
    return getOrInitCheckpoint(seal.laneKey(), seal.oldEpoch(), now);
  }

  public long dynamoTransactionCount() {
    return dynamoTransactions.get();
  }

  public long totalAppliedRecordCount() {
    return totalAppliedRecords.get();
  }

  public double averageTxMillis() {
    long txs = dynamoTransactions.get();
    return txs == 0 ? 0.0 : (totalTxLatencyNanos.get() / 1_000_000.0) / txs;
  }

  public long totalReadCallCount() {
    return totalReadCalls.get();
  }

  private void executeTransaction(List<TransactWriteItem> txItems, int recordCount) {
    long txStart = System.nanoTime();
    dynamoDb.transactWriteItems(TransactWriteItemsRequest.builder().transactItems(txItems).build());
    totalTxLatencyNanos.addAndGet(System.nanoTime() - txStart);
    dynamoTransactions.incrementAndGet();
    totalAppliedRecords.addAndGet(recordCount);
  }

  private JournalApplyOutcome handleCanceledTransaction(
      MutationBatch batch, Instant now, TransactionCanceledException original) {
    JournalCheckpoint freshCp = findCheckpointFresh(batch.laneKey(), batch.epoch()).orElse(null);
    long lastAppliedSeq = freshCp == null ? 0L : freshCp.lastAppliedSeq();
    String lastAppliedHash = freshCp == null ? "GENESIS" : freshCp.lastAppliedHash();
    boolean sealed = freshCp != null && freshCp.sealed();

    if (batch.toSeq() <= lastAppliedSeq) {
      return verifyAlreadyAppliedPayload(batch);
    }
    if (sealed) {
      return JournalApplyOutcome.STALE_POST_SEAL_REJECTED;
    }
    if (batch.fromSeq() <= lastAppliedSeq) {
      MutationBatch suffix =
          chainVerifier.extractVerifiedUncommittedSuffix(
              batch,
              loadCommittedRecords(batch.laneKey(), batch.epoch()),
              lastAppliedSeq,
              lastAppliedHash);
      if (suffix == null) {
        return JournalApplyOutcome.CONFLICTING_DUPLICATE;
      }
      List<TransactWriteItem> suffixItems =
          codec.buildBatchTransactionItems(suffix, false, lastAppliedSeq, lastAppliedHash, now);
      try {
        executeTransaction(suffixItems, suffix.records().size());
        return JournalApplyOutcome.APPLIED;
      } catch (TransactionCanceledException retryEx) {
        return classifyFinalCancellation(suffix, retryEx);
      }
    }
    if (batch.fromSeq() != lastAppliedSeq + 1L) {
      return JournalApplyOutcome.GAP_DETECTED;
    }
    if (!lastAppliedHash.equals(batch.priorHash())) {
      return JournalApplyOutcome.HASH_MISMATCH;
    }
    throw original;
  }

  private JournalApplyOutcome classifyFinalCancellation(
      MutationBatch batch, TransactionCanceledException original) {
    JournalCheckpoint freshCp = findCheckpointFresh(batch.laneKey(), batch.epoch()).orElse(null);
    if (freshCp != null) {
      if (batch.toSeq() <= freshCp.lastAppliedSeq()) {
        return verifyAlreadyAppliedPayload(batch);
      }
      if (freshCp.sealed()) {
        return JournalApplyOutcome.STALE_POST_SEAL_REJECTED;
      }
      if (batch.fromSeq() != freshCp.lastAppliedSeq() + 1L) {
        return JournalApplyOutcome.GAP_DETECTED;
      }
      if (!freshCp.lastAppliedHash().equals(batch.priorHash())) {
        return JournalApplyOutcome.HASH_MISMATCH;
      }
    }
    throw original;
  }

  private JournalApplyOutcome verifyAlreadyAppliedPayload(MutationBatch incoming) {
    String exactEpochSeq = formatEpochSeq(incoming.epoch(), incoming.fromSeq(), incoming.toSeq());
    GetItemResponse exactResp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_JOURNAL)
                .key(
                    Map.of(
                        "lane_key",
                        s(incoming.laneKey().fifoGroupId()),
                        "epoch_seq",
                        s(exactEpochSeq)))
                .consistentRead(true)
                .build());
    if (exactResp.hasItem() && exactResp.item().containsKey("payload_json")) {
      MutationBatch stored =
          codec.fromJson(exactResp.item().get("payload_json").s(), MutationBatch.class);
      if (stored.payloadHash().equals(incoming.payloadHash())
          && stored.endHash().equals(incoming.endHash())
          && stored.priorHash().equals(incoming.priorHash())) {
        return JournalApplyOutcome.DUPLICATE;
      }
      return JournalApplyOutcome.CONFLICTING_DUPLICATE;
    }

    Map<Long, MutationRecord> committedBySeq =
        loadCommittedRecords(incoming.laneKey(), incoming.epoch());
    for (MutationRecord rec : incoming.records()) {
      MutationRecord storedRec = committedBySeq.get(rec.sequence());
      if (storedRec == null
          || !storedRec.payloadHash().equals(rec.payloadHash())
          || !storedRec.endHash().equals(rec.endHash())
          || !storedRec.priorHash().equals(rec.priorHash())
          || storedRec.mutationType() != rec.mutationType()) {
        return JournalApplyOutcome.CONFLICTING_DUPLICATE;
      }
    }
    return JournalApplyOutcome.DUPLICATE;
  }

  private Map<Long, MutationRecord> loadCommittedRecords(LaneKey laneKey, long epoch) {
    String prefix = String.format("e%010d#", epoch);
    Map<Long, MutationRecord> bySeq = new LinkedHashMap<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      QueryRequest.Builder req =
          QueryRequest.builder()
              .tableName(TBL_JOURNAL)
              .keyConditionExpression("lane_key = :lk AND begins_with(epoch_seq, :pref)")
              .expressionAttributeValues(
                  Map.of(":lk", s(laneKey.fifoGroupId()), ":pref", s(prefix)))
              .consistentRead(true);
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      QueryResponse resp = dynamoDb.query(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        MutationBatch b = codec.fromJson(item.get("payload_json").s(), MutationBatch.class);
        for (MutationRecord r : b.records()) {
          bySeq.put(r.sequence(), r);
        }
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    return bySeq;
  }

  private Optional<JournalCheckpoint> findCheckpointFresh(LaneKey laneKey, long epoch) {
    totalReadCalls.incrementAndGet();
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s(checkpointControlKey(laneKey, epoch))))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(
        codec.fromJson(resp.item().get("payload_json").s(), JournalCheckpoint.class));
  }
}
