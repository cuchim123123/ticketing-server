package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Atomic conditional CAS DynamoDB lease and lifecycle control-plane repository.
 *
 * <p>Every write uses DynamoDB {@code ConditionExpression} checking exact {@code epoch}, {@code
 * lease_state}, {@code owner_instance_id}, {@code lease_version}, and expiry bounds, and every read
 * uses {@code consistentRead(true)}. Zero unconditional lease writes and zero JVM-wide {@code
 * synchronized} locks exist.
 */
public final class DynamoDbLeaseStore {
  static final String TBL_CONTROL = "inventory_lane_control";

  private final DynamoDbClient dynamoDb;
  private final ObjectMapper objectMapper;
  private final AtomicLong totalLeaseReadCalls = new AtomicLong();

  public DynamoDbLeaseStore(DynamoDbClient dynamoDb, ObjectMapper objectMapper) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  public LaneLease acquireInitialLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds) {
    return acquireInitialLease(laneKey, ownerInstanceId, "", now, leaseSeconds);
  }

  public LaneLease acquireInitialLease(
      LaneKey laneKey,
      String ownerInstanceId,
      String ownerEndpoint,
      Instant now,
      int leaseSeconds) {
    Optional<LaneLease> existing = findLeaseFresh(laneKey);
    if (existing.isPresent()) {
      LaneLease cur = existing.get();
      if (cur.state() == LaneLifecycleState.ACTIVE
          && ownerInstanceId.equals(cur.ownerInstanceId())
          && now.isBefore(cur.leaseNotAfter())) {
        return cur;
      }
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Cannot acquire initial lease over existing lane state "
              + cur.state()
              + " owned by "
              + cur.ownerInstanceId());
    }

    LaneLease fresh =
        new LaneLease(
            laneKey,
            1L,
            ownerInstanceId,
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds),
            1L,
            ownerEndpoint);
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(toLeaseItem(fresh))
              .conditionExpression("attribute_not_exists(lane_key)")
              .build());
      return fresh;
    } catch (ConditionalCheckFailedException ex) {
      LaneLease raced =
          findLeaseFresh(laneKey)
              .orElseThrow(
                  () ->
                      new InventoryDomainException(
                          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                          "Concurrent lease conflict on lane " + laneKey.fifoGroupId()));
      if (raced.state() == LaneLifecycleState.ACTIVE
          && ownerInstanceId.equals(raced.ownerInstanceId())
          && now.isBefore(raced.leaseNotAfter())) {
        return raced;
      }
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Lane lease already owned by " + raced.ownerInstanceId());
    }
  }

  public Optional<LaneLease> findLeaseFresh(LaneKey laneKey) {
    totalLeaseReadCalls.incrementAndGet();
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s(leaseControlKey(laneKey))))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(fromJson(resp.item().get("payload_json").s(), LaneLease.class));
  }

  public List<LaneLease> listAllLeases() {
    List<LaneLease> result = new ArrayList<>();
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req =
          ScanRequest.builder()
              .tableName(TBL_CONTROL)
              .filterExpression("begins_with(lane_key, :pref)")
              .expressionAttributeValues(Map.of(":pref", s("LEASE#")))
              .consistentRead(true);
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      ScanResponse resp = dynamoDb.scan(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        if (item.containsKey("payload_json")) {
          result.add(fromJson(item.get("payload_json").s(), LaneLease.class));
        }
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    return List.copyOf(result);
  }

  public Optional<LaneLease> renewOwnedLease(
      LaneLease currentLease, Instant now, int leaseSeconds) {
    if (currentLease.state() != LaneLifecycleState.ACTIVE
        || !now.isBefore(currentLease.leaseNotAfter())) {
      return Optional.empty();
    }
    LaneLease extended =
        new LaneLease(
            currentLease.laneKey(),
            currentLease.epoch(),
            currentLease.ownerInstanceId(),
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds),
            currentLease.version() + 1L,
            currentLease.ownerEndpoint());
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(toLeaseItem(extended))
              .conditionExpression(
                  "epoch = :e AND lease_state = :active AND lease_state <> :cancelled "
                      + "AND owner_instance_id = :owner "
                      + "AND lease_version = :ver AND lease_not_after_ms > :nowMs")
              .expressionAttributeValues(
                  Map.of(
                      ":e",
                      n(currentLease.epoch()),
                      ":active",
                      s(LaneLifecycleState.ACTIVE.name()),
                      ":cancelled",
                      s(LaneLifecycleState.CANCELLED.name()),
                      ":owner",
                      s(currentLease.ownerInstanceId()),
                      ":ver",
                      n(currentLease.version()),
                      ":nowMs",
                      n(now.toEpochMilli())))
              .build());
      return Optional.of(extended);
    } catch (ConditionalCheckFailedException ex) {
      return Optional.empty();
    }
  }

  public boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now) {
    Optional<LaneLease> existingOpt = findLeaseFresh(laneKey);
    if (existingOpt.isEmpty()) {
      return false;
    }
    LaneLease cur = existingOpt.get();
    if (cur.state() == LaneLifecycleState.CANCELLED) {
      return nextState == LaneLifecycleState.CANCELLED;
    }
    if (cur.epoch() != expectedEpoch
        || cur.state() != expectedCurrentState
        || (expectedVersion > 0 && cur.version() != expectedVersion)) {
      return false;
    }
    LaneLease updated =
        new LaneLease(
            cur.laneKey(),
            cur.epoch(),
            cur.ownerInstanceId(),
            nextState,
            cur.leaseNotAfter(),
            cur.version() + 1L,
            cur.ownerEndpoint());
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(toLeaseItem(updated))
              .conditionExpression(
                  "epoch = :e AND lease_state = :curState AND lease_state <> :cancelled "
                      + "AND lease_version = :ver")
              .expressionAttributeValues(
                  Map.of(
                      ":e",
                      n(cur.epoch()),
                      ":curState",
                      s(expectedCurrentState.name()),
                      ":cancelled",
                      s(LaneLifecycleState.CANCELLED.name()),
                      ":ver",
                      n(cur.version())))
              .build());
      return true;
    } catch (ConditionalCheckFailedException ex) {
      return false;
    }
  }

  public boolean claimOrAdvanceRecoveryState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      String recoveryOwnerInstanceId,
      String recoveryOwnerEndpoint,
      Instant now,
      int recoveryLeaseSeconds) {
    Optional<LaneLease> existingOpt = findLeaseFresh(laneKey);
    if (existingOpt.isEmpty()) {
      return false;
    }
    LaneLease cur = existingOpt.get();
    if (cur.state() == LaneLifecycleState.CANCELLED
        || cur.epoch() != expectedEpoch
        || cur.state() != expectedCurrentState
        || (expectedVersion > 0 && cur.version() != expectedVersion)) {
      return false;
    }
    boolean isInitialClaim =
        expectedCurrentState == LaneLifecycleState.FENCING
            && nextState == LaneLifecycleState.SEALING;
    boolean ownerMatches = recoveryOwnerInstanceId.equals(cur.ownerInstanceId());
    boolean takeoverExpiredRecovery =
        !isInitialClaim && !ownerMatches && !now.isBefore(cur.leaseNotAfter());
    if (!isInitialClaim && !ownerMatches && !takeoverExpiredRecovery) {
      return false;
    }
    Instant nextExpiry = now.plusSeconds(Math.max(15, recoveryLeaseSeconds));
    LaneLease updated =
        new LaneLease(
            cur.laneKey(),
            cur.epoch(),
            recoveryOwnerInstanceId,
            nextState,
            nextExpiry,
            cur.version() + 1L,
            recoveryOwnerEndpoint == null ? "" : recoveryOwnerEndpoint);
    Map<String, AttributeValue> exprVals = new LinkedHashMap<>();
    exprVals.put(":e", n(cur.epoch()));
    exprVals.put(":curState", s(expectedCurrentState.name()));
    exprVals.put(":cancelled", s(LaneLifecycleState.CANCELLED.name()));
    exprVals.put(":ver", n(cur.version()));
    String cond =
        "epoch = :e AND lease_state = :curState AND lease_state <> :cancelled "
            + "AND lease_version = :ver";
    if (!isInitialClaim) {
      exprVals.put(":owner", s(recoveryOwnerInstanceId));
      exprVals.put(":nowMs", n(now.toEpochMilli()));
      cond += " AND (owner_instance_id = :owner OR lease_not_after_ms <= :nowMs)";
    }
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(toLeaseItem(updated))
              .conditionExpression(cond)
              .expressionAttributeValues(exprVals)
              .build());
      return true;
    } catch (ConditionalCheckFailedException ex) {
      return false;
    }
  }

  public LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      Instant now,
      int leaseSeconds) {
    return activateNewEpochLease(
        laneKey, oldEpoch, expectedVersion, newOwnerInstanceId, "", now, leaseSeconds);
  }

  public LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      String newOwnerEndpoint,
      Instant now,
      int leaseSeconds) {
    LaneLease cur =
        findLeaseFresh(laneKey)
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                        "Missing lease for epoch activation on " + laneKey.fifoGroupId()));
    if (cur.epoch() != oldEpoch
        || cur.state() != LaneLifecycleState.VERIFYING
        || !newOwnerInstanceId.equals(cur.ownerInstanceId())
        || (expectedVersion > 0 && cur.version() != expectedVersion)) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Conditional epoch activation requires VERIFYING state owned by "
              + newOwnerInstanceId
              + " at epoch "
              + oldEpoch
              + " (found state="
              + cur.state()
              + " owner="
              + cur.ownerInstanceId()
              + " epoch="
              + cur.epoch()
              + ")");
    }
    LaneLease next =
        new LaneLease(
            laneKey,
            oldEpoch + 1L,
            newOwnerInstanceId,
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds),
            cur.version() + 1L,
            newOwnerEndpoint);
    try {
      dynamoDb.putItem(
          PutItemRequest.builder()
              .tableName(TBL_CONTROL)
              .item(toLeaseItem(next))
              .conditionExpression(
                  "epoch = :oldEpoch AND lease_state = :verifying AND lease_state <> :cancelled "
                      + "AND owner_instance_id = :owner AND lease_version = :ver")
              .expressionAttributeValues(
                  Map.of(
                      ":oldEpoch",
                      n(oldEpoch),
                      ":verifying",
                      s(LaneLifecycleState.VERIFYING.name()),
                      ":cancelled",
                      s(LaneLifecycleState.CANCELLED.name()),
                      ":owner",
                      s(newOwnerInstanceId),
                      ":ver",
                      n(cur.version())))
              .build());
      return next;
    } catch (ConditionalCheckFailedException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Concurrent epoch transition conflict on lane " + laneKey.fifoGroupId());
    }
  }

  public long totalLeaseReadCallCount() {
    return totalLeaseReadCalls.get();
  }

  private Map<String, AttributeValue> toLeaseItem(LaneLease lease) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(leaseControlKey(lease.laneKey())));
    item.put("epoch", n(lease.epoch()));
    item.put("lease_state", s(lease.state().name()));
    item.put("owner_instance_id", s(lease.ownerInstanceId()));
    item.put("lease_not_after_ms", n(lease.leaseNotAfter().toEpochMilli()));
    item.put("lease_version", n(lease.version()));
    item.put("payload_json", s(toJson(lease)));
    return item;
  }

  static String leaseControlKey(LaneKey key) {
    return "LEASE#" + key.fifoGroupId();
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
      throw new IllegalStateException("Failed serializing DynamoDB lease", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed deserializing DynamoDB lease", ex);
    }
  }
}
