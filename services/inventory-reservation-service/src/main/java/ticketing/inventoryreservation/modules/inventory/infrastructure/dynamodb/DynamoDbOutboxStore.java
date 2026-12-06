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
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ReturnValue;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;

/**
 * Multi-instance-safe durable DynamoDB integration outbox store. Reads directly from DynamoDB
 * rather than a JVM-local map so any instance can relay unpublished events left behind by another
 * crashed instance.
 */
public final class DynamoDbOutboxStore {
  static final String TBL_OUTBOX = "inventory_outbox";
  static final String GSI_UNPUBLISHED = "gsi_unpublished_outbox";

  private final DynamoDbClient dynamoDb;
  private final ObjectMapper objectMapper;

  public DynamoDbOutboxStore(DynamoDbClient dynamoDb, ObjectMapper objectMapper) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  public List<OutboxEventRecord> listAll() {
    List<OutboxEventRecord> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req = ScanRequest.builder().tableName(TBL_OUTBOX).consistentRead(true);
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

  public List<OutboxEventRecord> listUnpublished(int limit) {
    int cap = Math.max(1, limit);
    try {
      List<OutboxEventRecord> indexed = queryUnpublishedByGsi(cap);
      return indexed;
    } catch (DynamoDbException ex) {
      return scanUnpublishedFallback(cap);
    }
  }

  private List<OutboxEventRecord> queryUnpublishedByGsi(int cap) {
    List<OutboxEventRecord> list = new ArrayList<>(cap);
    Map<String, AttributeValue> lastKey = null;
    do {
      QueryRequest.Builder req =
          QueryRequest.builder()
              .tableName(TBL_OUTBOX)
              .indexName(GSI_UNPUBLISHED)
              .keyConditionExpression("published_flag = :p")
              .expressionAttributeValues(Map.of(":p", s("NO")))
              .scanIndexForward(true)
              .limit(cap - list.size());
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      QueryResponse resp = dynamoDb.query(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        list.add(fromJson(item.get("payload_json").s(), OutboxEventRecord.class));
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty() && list.size() < cap);
    return List.copyOf(list);
  }

  private List<OutboxEventRecord> scanUnpublishedFallback(int cap) {
    List<OutboxEventRecord> list = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req =
          ScanRequest.builder()
              .tableName(TBL_OUTBOX)
              .filterExpression("published_flag = :p")
              .expressionAttributeValues(Map.of(":p", s("NO")))
              .consistentRead(true);
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      ScanResponse resp = dynamoDb.scan(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        list.add(fromJson(item.get("payload_json").s(), OutboxEventRecord.class));
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty() && list.size() < cap * 2);
    list.sort(Comparator.comparing(OutboxEventRecord::occurredAt));
    return list.size() <= cap ? List.copyOf(list) : List.copyOf(list.subList(0, cap));
  }

  public void markPublished(OutboxEventRecord record) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("outbox_id", s(record.eventId().toString()));
    item.put("published_flag", s("YES"));
    item.put("occurred_at", s(record.occurredAt().toString() + "#" + record.eventId()));
    item.put("payload_json", s(toJson(record)));
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_OUTBOX)
              .item(item)
              .conditionExpression("attribute_exists(outbox_id)")
              .build());
    } catch (ConditionalCheckFailedException ex) {
      // Outbox item already absent; idempotent no-op
      return;
    }
  }

  public boolean tryClaimItem(
      OutboxEventRecord record, String ownerInstanceId, Instant now, int leaseSeconds) {
    long nowMs = now.toEpochMilli();
    long untilMs = now.plusSeconds(Math.max(5, leaseSeconds)).toEpochMilli();
    try {
      dynamoDb.updateItem(
          UpdateItemRequest.builder()
              .tableName(TBL_OUTBOX)
              .key(Map.of("outbox_id", s(record.eventId().toString())))
              .updateExpression("SET lease_owner = :owner, lease_until_ms = :until")
              .conditionExpression(
                  "published_flag = :no AND (attribute_not_exists(lease_until_ms)"
                      + " OR lease_until_ms < :nowMs OR lease_owner = :owner)")
              .expressionAttributeValues(
                  Map.of(
                      ":owner", s(ownerInstanceId),
                      ":until", n(untilMs),
                      ":no", s("NO"),
                      ":nowMs", n(nowMs)))
              .build());
      return true;
    } catch (ConditionalCheckFailedException ex) {
      return false;
    }
  }

  public int recordFailure(
      OutboxEventRecord record, String errorMessage, Instant now, int maxAttempts) {
    String err = errorMessage == null ? "outbox relay error" : errorMessage;
    if (err.length() > 512) {
      err = err.substring(0, 512);
    }
    UpdateItemResponse resp =
        dynamoDb.updateItem(
            UpdateItemRequest.builder()
                .tableName(TBL_OUTBOX)
                .key(Map.of("outbox_id", s(record.eventId().toString())))
                .updateExpression(
                    "SET attempt_count = if_not_exists(attempt_count, :zero) + :one,"
                        + " last_error = :err, last_failed_at = :ts, lease_until_ms = :zero")
                .expressionAttributeValues(
                    Map.of(
                        ":zero", n(0L),
                        ":one", n(1L),
                        ":err", s(err),
                        ":ts", s(now.toString())))
                .returnValues(ReturnValue.UPDATED_NEW)
                .build());
    int attempts = 1;
    if (resp.hasAttributes() && resp.attributes().containsKey("attempt_count")) {
      attempts = Integer.parseInt(resp.attributes().get("attempt_count").n());
    }
    if (attempts >= Math.max(1, maxAttempts)) {
      try {
        dynamoDb.updateItem(
            UpdateItemRequest.builder()
                .tableName(TBL_OUTBOX)
                .key(Map.of("outbox_id", s(record.eventId().toString())))
                .updateExpression("SET published_flag = :poison, poisoned_at = :ts")
                .conditionExpression("published_flag = :no")
                .expressionAttributeValues(
                    Map.of(":poison", s("POISON"), ":no", s("NO"), ":ts", s(now.toString())))
                .build());
      } catch (ConditionalCheckFailedException ex) {
        return attempts;
      }
    }
    return attempts;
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
      throw new IllegalStateException("Failed serializing DynamoDB outbox record", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed deserializing DynamoDB outbox record", ex);
    }
  }
}
