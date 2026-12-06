package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Stages in-memory reservation/operation projections and deterministic outbox records pre-commit.
 */
final class InMemoryJournalEffectStager {
  private InMemoryJournalEffectStager() {}

  static List<OutboxEventRecord> stageEffects(
      MutationBatch batch,
      DynamoDbJournalItemCodec codec,
      Map<UUID, ReservationSnapshot> resUpdates,
      Map<String, ReservationSnapshot> opUpdates,
      Instant now) {
    List<OutboxEventRecord> outboxUpdates = new ArrayList<>();
    for (MutationRecord rec : batch.records()) {
      if (rec.reservationId() != null
          && DynamoDbJournalItemCodec.isReservationSnapshotDetail(rec.mutationType())) {
        ReservationSnapshot snap = codec.fromJson(rec.detailJson(), ReservationSnapshot.class);
        if (rec.mutationType() == MutationType.RESERVE
            && snap.status() == ReservationStatus.PROVISIONAL) {
          snap = DynamoDbJournalItemCodec.promoteToHeld(snap);
        }
        resUpdates.put(snap.reservationId(), snap);
        opUpdates.put(snap.operationId(), snap);
      }
      String eventType = DynamoDbJournalItemCodec.mapOutboxEventType(rec.mutationType());
      if (eventType != null) {
        UUID detId =
            DynamoDbJournalItemCodec.deterministicOutboxEventId(
                batch.laneKey(), rec.epoch(), rec.sequence(), eventType);
        String payloadJson = rec.detailJson();
        if (rec.mutationType() == MutationType.RESERVE) {
          ReservationSnapshot reserveSnap =
              codec.fromJson(rec.detailJson(), ReservationSnapshot.class);
          if (reserveSnap.status() == ReservationStatus.PROVISIONAL) {
            reserveSnap = DynamoDbJournalItemCodec.promoteToHeld(reserveSnap);
          }
          payloadJson = codec.toJson(reserveSnap);
        }
        UUID aggregateId =
            rec.reservationId() != null ? rec.reservationId() : batch.laneKey().performanceId();
        outboxUpdates.add(
            new OutboxEventRecord(
                detId,
                "ticketing.inventory.events.v1",
                batch.laneKey().fifoGroupId(),
                eventType,
                aggregateId,
                rec.epoch(),
                rec.sequence(),
                payloadJson,
                now));
      }
    }
    return outboxUpdates;
  }
}
