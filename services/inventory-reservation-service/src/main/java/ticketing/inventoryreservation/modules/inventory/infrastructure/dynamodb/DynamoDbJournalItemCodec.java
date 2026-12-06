package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Shared DynamoDB journal item codec & atomic {@link TransactWriteItem} builder ensuring
 * deterministic outbox IDs, deduplicated per-PK projections within multi-record batches, and {@code
 * PROVISIONAL -> HELD} promotion.
 */
final class DynamoDbJournalItemCodec {
  static final String TBL_CONTROL = "inventory_lane_control";
  static final String TBL_JOURNAL = "inventory_lane_journal";
  static final String TBL_RESERVATIONS = "inventory_reservations";
  static final String TBL_OPERATIONS = "inventory_operations";
  static final String TBL_OUTBOX = "inventory_outbox";

  private final ObjectMapper objectMapper;

  DynamoDbJournalItemCodec(ObjectMapper objectMapper) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  List<TransactWriteItem> buildBatchTransactionItems(
      MutationBatch batch,
      boolean allowGenesisInsert,
      long expectedLastSeq,
      String expectedLastHash,
      Instant now) {
    List<TransactWriteItem> txItems = new ArrayList<>();
    txItems.add(buildJournalPut(batch, now));
    txItems.add(
        buildCheckpointPut(batch, allowGenesisInsert, expectedLastSeq, expectedLastHash, now));

    Map<UUID, ReservationSnapshot> finalReservations = new LinkedHashMap<>();
    Map<String, ReservationSnapshot> finalOperations = new LinkedHashMap<>();
    for (MutationRecord rec : batch.records()) {
      if (rec.reservationId() != null && isReservationSnapshotDetail(rec.mutationType())) {
        ReservationSnapshot snap = fromJson(rec.detailJson(), ReservationSnapshot.class);
        if (rec.mutationType() == MutationType.RESERVE
            && snap.status() == ReservationStatus.PROVISIONAL) {
          snap = promoteToHeld(snap);
        }
        finalReservations.put(snap.reservationId(), snap);
        finalOperations.put(snap.operationId(), snap);
      }
    }

    for (ReservationSnapshot snap : finalReservations.values()) {
      txItems.add(buildReservationPut(snap));
    }
    for (Map.Entry<String, ReservationSnapshot> entry : finalOperations.entrySet()) {
      txItems.add(buildOperationPut(entry.getKey(), entry.getValue()));
    }
    for (MutationRecord rec : batch.records()) {
      String eventType = mapOutboxEventType(rec.mutationType());
      if (eventType != null) {
        txItems.add(buildOutboxPut(batch, rec, eventType, now));
      }
    }
    if (txItems.size() > 100) {
      throw new IllegalStateException(
          "DynamoDB TransactWriteItems limit exceeded: " + txItems.size() + " > 100");
    }
    return txItems;
  }

  Map<String, AttributeValue> toCheckpointItem(JournalCheckpoint cp) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(checkpointControlKey(cp.laneKey(), cp.epoch())));
    item.put("epoch", n(cp.epoch()));
    item.put("last_applied_seq", n(cp.lastAppliedSeq()));
    item.put("last_applied_hash", s(cp.lastAppliedHash()));
    item.put("sealed_flag", s(cp.sealed() ? "YES" : "NO"));
    item.put("payload_json", s(toJson(cp)));
    return item;
  }

  String toJson(Object value) {
    try {
      return objectMapper.writeValueAsString(value);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed serializing DynamoDB transaction record", ex);
    }
  }

  <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException(
          "Failed deserializing DynamoDB record as " + type.getSimpleName(), ex);
    }
  }

  static UUID deterministicOutboxEventId(
      LaneKey laneKey, long epoch, long sequence, String eventType) {
    String seed =
        "outbox:" + laneKey.fifoGroupId() + ":e" + epoch + ":s" + sequence + ":" + eventType;
    return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
  }

  static ReservationSnapshot promoteToHeld(ReservationSnapshot snap) {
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
        ReservationStatus.HELD,
        snap.acceptedAt(),
        snap.checkoutDeadline(),
        snap.lines(),
        snap.permitBindingKey());
  }

  static boolean isReservationSnapshotDetail(MutationType type) {
    return type == MutationType.RESERVE
        || type == MutationType.COMMIT
        || type == MutationType.RELEASE
        || type == MutationType.RELEASE_RETIRE
        || type == MutationType.RESTORE
        || type == MutationType.RETIRE;
  }

  static String mapOutboxEventType(MutationType type) {
    if (type == MutationType.RESERVE) {
      return "ReservationAccepted";
    }
    if (type == MutationType.COMMIT) {
      return "ReservationCommitted";
    }
    if (type == MutationType.RELEASE || type == MutationType.RELEASE_RETIRE) {
      return "ReservationReleased";
    }
    if (type == MutationType.PREPARE_ALLOCATION
        || type == MutationType.ACTIVATE_POLICY
        || type == MutationType.CLOSE_CAMPAIGN
        || type == MutationType.RESTORE
        || type == MutationType.RETIRE
        || type == MutationType.TRANSFER_SOURCE_DEBIT
        || type == MutationType.TRANSFER_DEST_CREDIT
        || type == MutationType.COMPLETE_TRANSFER_IN_TRANSIT) {
      return "OfferAvailabilityChanged";
    }
    return null;
  }

  static String checkpointControlKey(LaneKey key, long epoch) {
    return "CP#" + key.fifoGroupId() + "#e" + epoch;
  }

  static String formatEpochSeq(long epoch, long fromSeq, long toSeq) {
    return String.format("e%010d#s%012d-%012d", epoch, fromSeq, toSeq);
  }

  static AttributeValue s(String val) {
    return AttributeValue.builder().s(val).build();
  }

  static AttributeValue n(long val) {
    return AttributeValue.builder().n(Long.toString(val)).build();
  }

  private TransactWriteItem buildJournalPut(MutationBatch batch, Instant now) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("lane_key", s(batch.laneKey().fifoGroupId()));
    item.put("epoch_seq", s(formatEpochSeq(batch.epoch(), batch.fromSeq(), batch.toSeq())));
    item.put("epoch", n(batch.epoch()));
    item.put("from_seq", n(batch.fromSeq()));
    item.put("to_seq", n(batch.toSeq()));
    item.put("end_hash", s(batch.endHash()));
    item.put("payload_hash", s(batch.payloadHash()));
    item.put("payload_json", s(toJson(batch)));
    item.put("applied_at", s(now.toString()));
    return TransactWriteItem.builder()
        .put(
            Put.builder()
                .tableName(TBL_JOURNAL)
                .item(item)
                .conditionExpression("attribute_not_exists(epoch_seq)")
                .build())
        .build();
  }

  private TransactWriteItem buildCheckpointPut(
      MutationBatch batch,
      boolean allowGenesisInsert,
      long expectedLastSeq,
      String expectedLastHash,
      Instant now) {
    JournalCheckpoint nextCp =
        new JournalCheckpoint(
            batch.laneKey(), batch.epoch(), batch.toSeq(), batch.endHash(), false, null, now);
    Put.Builder cpPut = Put.builder().tableName(TBL_CONTROL).item(toCheckpointItem(nextCp));
    String cond =
        allowGenesisInsert
            ? "attribute_not_exists(lane_key) OR "
                + "(last_applied_seq = :expectedSeq AND last_applied_hash = :expectedHash "
                + "AND sealed_flag = :notSealed)"
            : "last_applied_seq = :expectedSeq AND last_applied_hash = :expectedHash "
                + "AND sealed_flag = :notSealed";
    cpPut
        .conditionExpression(cond)
        .expressionAttributeValues(
            Map.of(
                ":expectedSeq",
                n(expectedLastSeq),
                ":expectedHash",
                s(expectedLastHash),
                ":notSealed",
                s("NO")));
    return TransactWriteItem.builder().put(cpPut.build()).build();
  }

  private TransactWriteItem buildReservationPut(ReservationSnapshot snap) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("reservation_id", s(snap.reservationId().toString()));
    item.put("item_key", s("SUMMARY"));
    item.put("performance_id", s(snap.performanceId().toString()));
    item.put("lane_id", n(snap.laneId()));
    item.put("payload_json", s(toJson(snap)));
    return TransactWriteItem.builder()
        .put(Put.builder().tableName(TBL_RESERVATIONS).item(item).build())
        .build();
  }

  private TransactWriteItem buildOperationPut(String operationKey, ReservationSnapshot snap) {
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("operation_key", s(operationKey));
    item.put("reservation_id", s(snap.reservationId().toString()));
    item.put("payload_json", s(toJson(snap)));
    return TransactWriteItem.builder()
        .put(Put.builder().tableName(TBL_OPERATIONS).item(item).build())
        .build();
  }

  private TransactWriteItem buildOutboxPut(
      MutationBatch batch, MutationRecord rec, String eventType, Instant now) {
    UUID eventId =
        deterministicOutboxEventId(batch.laneKey(), rec.epoch(), rec.sequence(), eventType);
    String payloadJson = rec.detailJson();
    if (rec.mutationType() == MutationType.RESERVE) {
      ReservationSnapshot reserveSnap = fromJson(rec.detailJson(), ReservationSnapshot.class);
      if (reserveSnap.status() == ReservationStatus.PROVISIONAL) {
        reserveSnap = promoteToHeld(reserveSnap);
      }
      payloadJson = toJson(reserveSnap);
    }
    UUID aggregateId =
        rec.reservationId() != null ? rec.reservationId() : batch.laneKey().performanceId();
    OutboxEventRecord outboxRecord =
        new OutboxEventRecord(
            eventId,
            "ticketing.inventory.events.v1",
            batch.laneKey().fifoGroupId(),
            eventType,
            aggregateId,
            rec.epoch(),
            rec.sequence(),
            payloadJson,
            now);
    Map<String, AttributeValue> item = new LinkedHashMap<>();
    item.put("outbox_id", s(eventId.toString()));
    item.put("published_flag", s("NO"));
    item.put("occurred_at", s(now.toString() + "#" + eventId));
    item.put("payload_json", s(toJson(outboxRecord)));
    return TransactWriteItem.builder()
        .put(
            Put.builder()
                .tableName(TBL_OUTBOX)
                .item(item)
                .conditionExpression("attribute_not_exists(outbox_id)")
                .build())
        .build();
  }
}
