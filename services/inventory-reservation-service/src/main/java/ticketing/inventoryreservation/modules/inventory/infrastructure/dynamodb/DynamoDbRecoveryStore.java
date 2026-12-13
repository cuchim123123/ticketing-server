package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ReturnValue;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Strongly consistent, fully paginated DynamoDB repository for journal batch queries, poison
 * staging, sequence-aligned certified snapshots, reservation/operation lookups, and escrow
 * transfers.
 */
public final class DynamoDbRecoveryStore {
  static final String TBL_CONTROL = "inventory_lane_control";
  static final String TBL_JOURNAL = "inventory_lane_journal";
  static final String TBL_RESERVATIONS = "inventory_reservations";
  static final String TBL_OPERATIONS = "inventory_operations";
  static final String TBL_POISON = "inventory_poison_staging";

  private static final Logger LOGGER = LoggerFactory.getLogger(DynamoDbRecoveryStore.class);

  private final DynamoDbClient dynamoDb;
  private final ObjectMapper objectMapper;
  private final Optional<S3CertifiedSnapshotBlobStore> snapshotBlobStore;
  private final DynamoDbPerformanceMetadataStore performanceMetadataStore;

  public DynamoDbRecoveryStore(DynamoDbClient dynamoDb, ObjectMapper objectMapper) {
    this(dynamoDb, objectMapper, null);
  }

  public DynamoDbRecoveryStore(
      DynamoDbClient dynamoDb,
      ObjectMapper objectMapper,
      S3CertifiedSnapshotBlobStore snapshotBlobStore) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.snapshotBlobStore = Optional.ofNullable(snapshotBlobStore);
    this.performanceMetadataStore =
        new DynamoDbPerformanceMetadataStore(this.dynamoDb, this.objectMapper);
  }

  public void saveCertifiedSnapshot(LaneStateSnapshot snapshot) {
    byte[] rawJson = toJson(snapshot).getBytes(StandardCharsets.UTF_8);
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(snapshotControlKey(snapshot.laneKey())));
    item.put("snapshot_epoch", n(snapshot.epoch()));
    item.put("snapshot_seq", n(snapshot.sequence()));
    item.put("epoch", n(snapshot.epoch()));
    item.put("sequence", n(snapshot.sequence()));
    item.put("end_hash", s(snapshot.endHash()));
    if (snapshotBlobStore.isPresent()) {
      S3CertifiedSnapshotBlobStore.StoredSnapshotBlob blob =
          snapshotBlobStore
              .get()
              .putCompressedSnapshot(
                  snapshot.laneKey(), snapshot.epoch(), snapshot.sequence(), rawJson);
      item.put("storage_mode", s("S3"));
      item.put("s3_bucket", s(blob.bucket()));
      item.put("s3_key", s(blob.objectKey()));
      item.put("snapshot_sha256", s(blob.sha256Hex()));
      item.put("compressed_bytes", n(blob.compressedBytes()));
    } else {
      byte[] compressed = S3CertifiedSnapshotBlobStore.gzip(rawJson);
      item.put("storage_mode", s("INLINE_GZIP"));
      item.put("payload_gzip_b64", s(Base64.getEncoder().encodeToString(compressed)));
      item.put("snapshot_sha256", s(S3CertifiedSnapshotBlobStore.sha256Hex(compressed)));
    }
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(item)
              .conditionExpression(
                  "attribute_not_exists(lane_key) OR snapshot_epoch < :e "
                      + "OR (snapshot_epoch = :e AND snapshot_seq < :s)")
              .expressionAttributeValues(
                  Map.of(":e", n(snapshot.epoch()), ":s", n(snapshot.sequence())))
              .build());
    } catch (ConditionalCheckFailedException ex) {
      LOGGER.debug(
          "Skipped stale certified snapshot pointer write for {} at epoch={} seq={}",
          snapshot.laneKey().fifoGroupId(),
          snapshot.epoch(),
          snapshot.sequence());
    }
  }

  public Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s(snapshotControlKey(laneKey))))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || resp.item().isEmpty()) {
      return Optional.empty();
    }
    Map<String, AttributeValue> item = resp.item();
    String mode = item.containsKey("storage_mode") ? item.get("storage_mode").s() : "LEGACY_INLINE";
    if ("S3".equals(mode)) {
      if (snapshotBlobStore.isEmpty()) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION,
            "S3 snapshot pointer found for "
                + laneKey.fifoGroupId()
                + " but S3CertifiedSnapshotBlobStore is not configured");
      }
      byte[] rawJson =
          snapshotBlobStore
              .get()
              .fetchAndVerify(
                  item.get("s3_bucket").s(),
                  item.get("s3_key").s(),
                  item.get("snapshot_sha256").s());
      return Optional.of(
          fromJson(new String(rawJson, StandardCharsets.UTF_8), LaneStateSnapshot.class));
    }
    if ("INLINE_GZIP".equals(mode)) {
      byte[] compressed = Base64.getDecoder().decode(item.get("payload_gzip_b64").s());
      S3CertifiedSnapshotBlobStore.verifySha256(
          compressed, item.get("snapshot_sha256").s(), snapshotControlKey(laneKey));
      byte[] rawJson = S3CertifiedSnapshotBlobStore.gunzip(compressed);
      return Optional.of(
          fromJson(new String(rawJson, StandardCharsets.UTF_8), LaneStateSnapshot.class));
    }
    if (!item.containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(item.get("payload_json").s(), LaneStateSnapshot.class));
  }

  public void stagePoisonMessage(PoisonRecord poison) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(poison.laneKey().fifoGroupId()));
    item.put("staged_key", s(poison.stagedAt().toString() + "#" + poison.poisonId()));
    item.put("epoch", n(poison.epoch()));
    item.put("reason", s(poison.reason()));
    item.put("payload_json", s(toJson(poison)));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_POISON).item(item).build());
  }

  public List<PoisonRecord> listPoisonMessages(LaneKey laneKey) {
    List<PoisonRecord> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      QueryRequest.Builder req =
          QueryRequest.builder()
              .tableName(TBL_POISON)
              .keyConditionExpression("lane_key = :lk")
              .expressionAttributeValues(Map.of(":lk", s(laneKey.fifoGroupId())))
              .consistentRead(true);
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      QueryResponse resp = dynamoDb.query(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        list.add(fromJson(item.get("payload_json").s(), PoisonRecord.class));
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    return List.copyOf(list);
  }

  public List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch) {
    String prefix = String.format("e%010d#", epoch);
    List<MutationBatch> batches = new ArrayList<>();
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
        batches.add(fromJson(item.get("payload_json").s(), MutationBatch.class));
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    batches.sort(Comparator.comparingLong(MutationBatch::fromSeq));
    return List.copyOf(batches);
  }

  public Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_RESERVATIONS)
                .key(
                    Map.of("reservation_id", s(reservationId.toString()), "item_key", s("SUMMARY")))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), ReservationSnapshot.class));
  }

  public Optional<ReservationSnapshot> findJournaledOperation(String operationId) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_OPERATIONS)
                .key(Map.of("operation_key", s(operationId)))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), ReservationSnapshot.class));
  }

  public List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId) {
    return performanceMetadataStore.enumeratePerformanceReservations(
        performanceId, this::listJournalBatches, this::findJournaledReservation);
  }

  public void savePerformanceCutoffs(PerformanceCutoffRecord cutoffs) {
    performanceMetadataStore.savePerformanceCutoffs(cutoffs);
  }

  public Optional<PerformanceCutoffRecord> findPerformanceCutoffs(UUID performanceId) {
    return performanceMetadataStore.findPerformanceCutoffs(performanceId);
  }

  public void saveTransfer(EscrowTransfer transfer) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s("TRANSFER#" + transfer.transferId()));
    item.put("epoch", n(1L));
    item.put("transfer_status", s(transfer.status().name()));
    item.put("payload_json", s(toJson(transfer)));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_CONTROL).item(item).build());
  }

  public Optional<EscrowTransfer> findTransfer(UUID transferId) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s("TRANSFER#" + transferId)))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), EscrowTransfer.class));
  }

  public boolean isCommandGroupQuarantined(String groupKey) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s("CMD_BARRIER#" + groupKey)))
                .consistentRead(true)
                .build());
    return resp.hasItem() && !resp.item().isEmpty();
  }

  public int incrementCommandRetryCount(
      String messageId, String groupKey, String errorMessage, Instant now) {
    String err = errorMessage == null ? "command error" : errorMessage;
    if (err.length() > 512) {
      err = err.substring(0, 512);
    }
    UpdateItemResponse resp =
        dynamoDb.updateItem(
            UpdateItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s("CMD_RETRY#" + messageId)))
                .updateExpression(
                    "SET attempt_count = if_not_exists(attempt_count, :zero) + :one,"
                        + " group_key = :gk, last_error = :err, updated_at = :ts")
                .expressionAttributeValues(
                    Map.of(
                        ":zero", n(0L),
                        ":one", n(1L),
                        ":gk", s(groupKey),
                        ":err", s(err),
                        ":ts", s(now.toString())))
                .returnValues(ReturnValue.UPDATED_NEW)
                .build());
    if (resp.hasAttributes() && resp.attributes().containsKey("attempt_count")) {
      return Integer.parseInt(resp.attributes().get("attempt_count").n());
    }
    return 1;
  }

  public void clearCommandRetryCount(String messageId) {
    dynamoDb.deleteItem(
        DeleteItemRequest.builder()
            .tableName(TBL_CONTROL)
            .key(Map.of("lane_key", s("CMD_RETRY#" + messageId)))
            .build());
  }

  public void quarantineCommandGroup(
      String groupKey,
      String messageId,
      String commandType,
      String rawPayload,
      String reason,
      Instant now) {
    Map<String, AttributeValue> barrier = new LinkedHashMap<>();
    barrier.put("lane_key", s("CMD_BARRIER#" + groupKey));
    barrier.put("group_key", s(groupKey));
    barrier.put("message_id", s(messageId));
    barrier.put("command_type", s(commandType == null ? "" : commandType));
    barrier.put("reason", s(reason == null ? "" : reason));
    barrier.put("quarantined_at", s(now.toString()));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_CONTROL).item(barrier).build());

    Map<String, AttributeValue> poison = new LinkedHashMap<>();
    poison.put("lane_key", s("CMD_POISON#" + groupKey));
    poison.put("staged_key", s(now.toString() + "#" + messageId));
    poison.put("epoch", n(0L));
    poison.put("reason", s(reason == null ? "COMMAND_POISON" : reason));
    poison.put("command_type", s(commandType == null ? "" : commandType));
    poison.put("raw_payload", s(rawPayload == null ? "" : rawPayload));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_POISON).item(poison).build());
  }

  static String snapshotControlKey(LaneKey key) {
    return "SNAPSHOT#" + key.fifoGroupId();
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
      throw new IllegalStateException("Failed serializing DynamoDB recovery record", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException(
          "Failed deserializing DynamoDB recovery record as " + type.getSimpleName(), ex);
    }
  }
}
