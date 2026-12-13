package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Strongly consistent base-table performance metadata and reservation enumeration store (zero
 * eventually-consistent GSI reads on financial refund barriers per AUD-10).
 */
final class DynamoDbPerformanceMetadataStore {
  private static final String TBL_CONTROL = "ticketing_inventory_control";
  private static final String TBL_RESERVATIONS = "ticketing_inventory_reservations";

  private final DynamoDbClient dynamoDb;
  private final ObjectMapper objectMapper;

  DynamoDbPerformanceMetadataStore(DynamoDbClient dynamoDb, ObjectMapper objectMapper) {
    this.dynamoDb = Objects.requireNonNull(dynamoDb, "dynamoDb required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  List<ReservationSnapshot> enumeratePerformanceReservations(
      UUID performanceId,
      BiFunction<LaneKey, Long, List<MutationBatch>> batchLoader,
      Function<UUID, Optional<ReservationSnapshot>> reservationLoader) {
    List<LaneLease> perfLeases = listPerformanceLeasesConsistent(performanceId);
    if (perfLeases.isEmpty()) {
      return scanPerformanceReservationsConsistent(performanceId);
    }
    Set<UUID> reservationIds = new LinkedHashSet<>();
    for (LaneLease lease : perfLeases) {
      for (long epoch = 1L; epoch <= lease.epoch(); epoch++) {
        List<MutationBatch> batches = batchLoader.apply(lease.laneKey(), epoch);
        for (MutationBatch batch : batches) {
          for (MutationRecord rec : batch.records()) {
            if (rec.reservationId() != null) {
              reservationIds.add(rec.reservationId());
            }
          }
        }
      }
    }
    List<ReservationSnapshot> result = new ArrayList<>(reservationIds.size());
    for (UUID resId : reservationIds) {
      reservationLoader.apply(resId).ifPresent(result::add);
    }
    result.sort(Comparator.comparing(ReservationSnapshot::acceptedAt));
    return List.copyOf(result);
  }

  void savePerformanceCutoffs(PerformanceCutoffRecord cutoffs) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(policyControlKey(cutoffs.performanceId())));
    item.put("last_sellable_at", s(cutoffs.lastSellableAt().toString()));
    item.put("check_in_closes_at", s(cutoffs.checkInClosesAt().toString()));
    item.put("payload_json", s(toJson(cutoffs)));
    dynamoDb.putItem(PutItemRequest.builder().tableName(TBL_CONTROL).item(item).build());
  }

  Optional<PerformanceCutoffRecord> findPerformanceCutoffs(UUID performanceId) {
    GetItemResponse resp =
        dynamoDb.getItem(
            GetItemRequest.builder()
                .tableName(TBL_CONTROL)
                .key(Map.of("lane_key", s(policyControlKey(performanceId))))
                .consistentRead(true)
                .build());
    if (!resp.hasItem() || !resp.item().containsKey("payload_json")) {
      return Optional.empty();
    }
    return Optional.of(
        fromJson(resp.item().get("payload_json").s(), PerformanceCutoffRecord.class));
  }

  private List<LaneLease> listPerformanceLeasesConsistent(UUID performanceId) {
    List<LaneLease> leases = new ArrayList<>();
    String prefix = "LEASE#" + performanceId + ":";
    Map<String, AttributeValue> lastKey = null;
    do {
      ScanRequest.Builder req =
          ScanRequest.builder()
              .tableName(TBL_CONTROL)
              .filterExpression("begins_with(lane_key, :pref)")
              .expressionAttributeValues(Map.of(":pref", s(prefix)))
              .consistentRead(true);
      if (lastKey != null && !lastKey.isEmpty()) {
        req.exclusiveStartKey(lastKey);
      }
      ScanResponse resp = dynamoDb.scan(req.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        if (item.containsKey("payload_json")) {
          leases.add(fromJson(item.get("payload_json").s(), LaneLease.class));
        }
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    return leases;
  }

  private List<ReservationSnapshot> scanPerformanceReservationsConsistent(UUID performanceId) {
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
        if (item.containsKey("payload_json")) {
          list.add(fromJson(item.get("payload_json").s(), ReservationSnapshot.class));
        }
      }
      lastKey = resp.hasLastEvaluatedKey() ? resp.lastEvaluatedKey() : null;
    } while (lastKey != null && !lastKey.isEmpty());
    list.sort(Comparator.comparing(ReservationSnapshot::acceptedAt));
    return List.copyOf(list);
  }

  private static String policyControlKey(UUID performanceId) {
    return "PERF_POLICY#" + performanceId;
  }

  private static AttributeValue s(String val) {
    return AttributeValue.builder().s(val).build();
  }

  private String toJson(Object value) {
    try {
      return objectMapper.writeValueAsString(value);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed serializing performance metadata", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException(
          "Failed deserializing performance metadata as " + type.getSimpleName(), ex);
    }
  }
}
