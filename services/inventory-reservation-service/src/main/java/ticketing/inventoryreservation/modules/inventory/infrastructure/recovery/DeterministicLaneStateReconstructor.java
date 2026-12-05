package ticketing.inventoryreservation.modules.inventory.infrastructure.recovery;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;

/**
 * Deterministic lane state reconstructor deriving sequence-aligned {@link LaneStateSnapshot}
 * strictly from durable DynamoDB journal history and verified base snapshots.
 */
public final class DeterministicLaneStateReconstructor implements LaneStateReconstructorPort {
  private final MutationChainVerifier chainVerifier;
  private final JournalMutationReplayApplier replayApplier;

  public DeterministicLaneStateReconstructor(HashPort hashPort, ObjectMapper objectMapper) {
    this.chainVerifier = new MutationChainVerifier(Objects.requireNonNull(hashPort, "hashPort"));
    this.replayApplier =
        new JournalMutationReplayApplier(Objects.requireNonNull(objectMapper, "objectMapper"));
  }

  @Override
  public LaneStateSnapshot reconstructAndVerify(
      LaneKey laneKey,
      long epoch,
      JournalCheckpoint sealedCheckpoint,
      Optional<LaneStateSnapshot> certifiedSnapshot,
      List<MutationBatch> journalBatches,
      Instant verifiedAt) {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(sealedCheckpoint, "sealedCheckpoint required");
    Objects.requireNonNull(journalBatches, "journalBatches required");

    if (!sealedCheckpoint.sealed() || sealedCheckpoint.epoch() != epoch) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Checkpoint is not sealed for expected epoch " + epoch);
    }

    ReconstructedLaneAccumulator state = new ReconstructedLaneAccumulator(laneKey, epoch);
    long replayFromSeq = 1L;
    String expectedPriorHash = "GENESIS";

    if (certifiedSnapshot.isPresent()) {
      LaneStateSnapshot snap = certifiedSnapshot.get();
      if (!snap.laneKey().equals(laneKey)) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION, "Snapshot laneKey mismatch");
      }
      if (snap.epoch() == epoch) {
        if (snap.sequence() > sealedCheckpoint.lastAppliedSeq()) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION,
              "Certified snapshot sequence "
                  + snap.sequence()
                  + " exceeds sealed checkpoint "
                  + sealedCheckpoint.lastAppliedSeq());
        }
        if (snap.sequence() == 0L) {
          if (!"GENESIS".equals(snap.endHash())) {
            throw new InventoryDomainException(
                InventoryErrorCode.CONSERVATION_VIOLATION,
                "Certified snapshot at seq=0 has non-GENESIS hash");
          }
          state.loadFromSnapshot(snap);
        } else {
          String expectedHashAtSnapSeq = findEndHashAtSeq(journalBatches, snap.sequence());
          if (expectedHashAtSnapSeq == null || !expectedHashAtSnapSeq.equals(snap.endHash())) {
            throw new InventoryDomainException(
                InventoryErrorCode.CONSERVATION_VIOLATION,
                "Certified snapshot endHash mismatch or missing journal history at seq="
                    + snap.sequence());
          }
          state.loadFromSnapshot(snap);
          replayFromSeq = snap.sequence() + 1L;
          expectedPriorHash = snap.endHash();
        }
      } else if (snap.epoch() < epoch) {
        state.loadFromSnapshot(snap);
        state.resetEpochChain();
      } else {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION,
            "Certified snapshot epoch " + snap.epoch() + " exceeds recovery epoch " + epoch);
      }
    }

    long chainSeq = 1L;
    String chainHash = "GENESIS";
    for (MutationBatch batch : journalBatches) {
      if (batch.epoch() != epoch || !batch.laneKey().equals(laneKey)) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION, "Journal batch lane/epoch mismatch");
      }
      if (batch.fromSeq() != chainSeq || !chainHash.equals(batch.priorHash())) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION,
            "Journal gap or priorHash mismatch at seq="
                + chainSeq
                + " (got fromSeq="
                + batch.fromSeq()
                + ")");
      }
      chainVerifier.assertBatchIntegrityValid(batch);
      chainSeq = batch.toSeq() + 1L;
      chainHash = batch.endHash();

      if (batch.toSeq() >= replayFromSeq) {
        if (batch.fromSeq() != replayFromSeq || !expectedPriorHash.equals(batch.priorHash())) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION,
              "Replay boundary mismatch at seq=" + replayFromSeq);
        }
        for (MutationRecord rec : batch.records()) {
          replayApplier.apply(state, rec);
        }
        replayFromSeq = batch.toSeq() + 1L;
        expectedPriorHash = batch.endHash();
      }
    }

    long finalSeq = replayFromSeq - 1L;
    long journalTailSeq = chainSeq - 1L;
    if (journalTailSeq != sealedCheckpoint.lastAppliedSeq()
        || !chainHash.equals(sealedCheckpoint.lastAppliedHash())
        || finalSeq != sealedCheckpoint.lastAppliedSeq()
        || !expectedPriorHash.equals(sealedCheckpoint.lastAppliedHash())) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Replayed state (seq="
              + finalSeq
              + ", hash="
              + expectedPriorHash
              + ") does not match sealed checkpoint (seq="
              + sealedCheckpoint.lastAppliedSeq()
              + ", hash="
              + sealedCheckpoint.lastAppliedHash()
              + ")");
    }
    return state.toSnapshot(LaneLifecycleState.VERIFYING, verifiedAt);
  }

  @Override
  public LaneStateSnapshot applyBatchToSnapshot(
      Optional<LaneStateSnapshot> baseSnapshot, MutationBatch batch, Instant appliedAt) {
    ReconstructedLaneAccumulator state =
        new ReconstructedLaneAccumulator(batch.laneKey(), batch.epoch());
    if (baseSnapshot.isPresent()) {
      LaneStateSnapshot base = baseSnapshot.get();
      state.loadFromSnapshot(base);
      if (base.epoch() < batch.epoch()) {
        state.resetEpochChain();
      }
    }
    chainVerifier.assertBatchIntegrityValid(batch);
    if (batch.fromSeq() != state.sequence + 1L || !state.endHash.equals(batch.priorHash())) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Cannot advance snapshot across non-contiguous batch fromSeq="
              + batch.fromSeq()
              + " expected="
              + (state.sequence + 1L));
    }
    for (MutationRecord rec : batch.records()) {
      replayApplier.apply(state, rec);
    }
    return state.toSnapshot(LaneLifecycleState.ACTIVE, appliedAt);
  }

  private static String findEndHashAtSeq(List<MutationBatch> batches, long targetSeq) {
    for (MutationBatch b : batches) {
      if (b.toSeq() == targetSeq) {
        return b.endHash();
      }
      if (targetSeq >= b.fromSeq() && targetSeq <= b.toSeq()) {
        for (MutationRecord r : b.records()) {
          if (r.sequence() == targetSeq) {
            return r.endHash();
          }
        }
      }
    }
    return null;
  }
}
