package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;

/**
 * Deterministic reconstruction and cryptographic verification of complete lane state solely from
 * durable DynamoDB journal history and (optionally) a sequence-aligned certified snapshot.
 */
public interface LaneStateReconstructorPort {
  LaneStateSnapshot reconstructAndVerify(
      LaneKey laneKey,
      long epoch,
      JournalCheckpoint sealedCheckpoint,
      Optional<LaneStateSnapshot> certifiedSnapshot,
      List<MutationBatch> journalBatches,
      Instant verifiedAt);

  LaneStateSnapshot applyBatchToSnapshot(
      Optional<LaneStateSnapshot> baseSnapshot, MutationBatch batch, Instant appliedAt);
}
