package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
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
  static final String GSI_PERFORMANCE_RESERVATIONS = "gsi_performance_reservations";
  static final String TBL_OPERATIONS = "inventory_operations";
  static final String TBL_POISON = "inventory_poison_staging";

  private final DynamoDbClient dynamoDb;
  private final ObjectMapper objectMapper;

  public DynamoDbRecoveryStore(DynamoDbClient dynamoDb, ObjectMapper objectMapper) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  public void saveCertifiedSnapshot(LaneStateSnapshot snapshot) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(snapshotControlKey(snapshot.laneKey())));
    item.put("epoch", n(snapshot.epoch()));
    item.put("sequence", n(snapshot.sequence()));
    item.put("end_hash", s(snapshot.endHash()));
    item.put("payload_json", s(toJson(snapshot)));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_CONTROL).item(item).build());
  }

  public Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s(snapshotControlKey(laneKey))))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), LaneStateSnapshot.class));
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
    try {
      return queryPerformanceReservationsByGsi(performanceId);
    } catch (DynamoDbException ex) {
      return scanPerformanceReservationsFallback(performanceId);
    }
  }

  private List<ReservationSnapshot> queryPerformanceReservationsByGsi(UUID performanceId) {
    List<ReservationSnapshot> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      QueryRequest.Builder req =
          QueryRequest.builder()
              .tableName(TBL_RESERVATIONS)
              .indexName(GSI_PERFORMANCE_RESERVATIONS)
              .keyConditionExpression("performance_id = :pid")
              .expressionAttributeValues(Map.of(":pid", s(performanceId.toString())));
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      QueryResponse resp = dynamoDb.query(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        if (item.containsKey("payload_json")) {
          list.add(fromJson(item.get("payload_json").s(), ReservationSnapshot.class));
        }
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    list.sort(Comparator.comparing(ReservationSnapshot::acceptedAt));
    return List.copyOf(list);
  }

  private List<ReservationSnapshot> scanPerformanceReservationsFallback(UUID performanceId) {
    List<ReservationSnapshot> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req =
          ScanRequest.builder()
              .tableName(TBL_RESERVATIONS)
              .filterExpression("item_key = :ik AND performance_id = :pid")
              .expressionAttributeValues(
                  Map.of(":ik", s("SUMMARY"), ":pid", s(performanceId.toString())))
              .consistentRead(true);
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
