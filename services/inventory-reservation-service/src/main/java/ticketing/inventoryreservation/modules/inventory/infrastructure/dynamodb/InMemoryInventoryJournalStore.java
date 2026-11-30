package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * In-memory DynamoDB-semantics journal, epoch control plane, outbox, and poison staging store.
 * Enforces ADR-01 conditional epoch fencing, contiguous sequence/hash verification, SEAL closure,
 * and durable poison staging prior to SQS deletion.
 */
public final class InMemoryInventoryJournalStore implements InventoryJournalStorePort {
  private final Map<LaneKey, LaneLease> leases = new ConcurrentHashMap<>();
  private final Map<String, JournalCheckpoint> checkpoints = new ConcurrentHashMap<>();
  private final Map<String, List<MutationBatch>> journalByLaneEpoch = new ConcurrentHashMap<>();
  private final Map<LaneKey, LaneStateSnapshot> certifiedSnapshots = new ConcurrentHashMap<>();
  private final Map<UUID, ReservationSnapshot> reservations = new ConcurrentHashMap<>();
  private final Map<String, ReservationSnapshot> operations = new ConcurrentHashMap<>();
  private final Map<LaneKey, List<PoisonRecord>> poisonStaging = new ConcurrentHashMap<>();
  private final List<OutboxEventRecord> outbox = new ArrayList<>();
  private final Set<String> appliedBatchKeys = ConcurrentHashMap.newKeySet();
  private final Map<UUID, EscrowTransfer> transfers = new ConcurrentHashMap<>();

  @Override
  public synchronized LaneLease acquireOrGetActiveLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds) {
    LaneLease current = leases.get(laneKey);
    if (current != null && current.isValidAt(now)) {
      return current;
    }
    long nextEpoch = current == null ? 1L : current.epoch() + 1L;
    LaneLease fresh =
        new LaneLease(
            laneKey,
            nextEpoch,
            ownerInstanceId,
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds));
    leases.put(laneKey, fresh);
    return fresh;
  }

  @Override
  public Optional<LaneLease> findLease(LaneKey laneKey) {
    return Optional.ofNullable(leases.get(laneKey));
  }

  @Override
  public synchronized boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now) {
    LaneLease cur = leases.get(laneKey);
    if (cur == null || cur.epoch() != expectedEpoch || cur.state() != expectedCurrentState) {
      return false;
    }
    leases.put(
        laneKey,
        new LaneLease(
            cur.laneKey(), cur.epoch(), cur.ownerInstanceId(), nextState, cur.leaseNotAfter()));
    return true;
  }

  @Override
  public synchronized LaneLease activateNewEpochLease(
      LaneKey laneKey, long oldEpoch, String newOwnerInstanceId, Instant now, int leaseSeconds) {
    LaneLease cur = leases.get(laneKey);
    if (cur == null || cur.epoch() != oldEpoch) {
      throw new IllegalStateException("Conditional epoch transition failed for " + laneKey);
    }
    LaneLease next =
        new LaneLease(
            laneKey,
            oldEpoch + 1L,
            newOwnerInstanceId,
            LaneLifecycleState.ACTIVE,
            now.plusSeconds(leaseSeconds));
    leases.put(laneKey, next);
    return next;
  }

  @Override
  public void saveCertifiedSnapshot(LaneStateSnapshot snapshot) {
    certifiedSnapshots.put(snapshot.laneKey(), snapshot);
  }

  @Override
  public Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey) {
    return Optional.ofNullable(certifiedSnapshots.get(laneKey));
  }

  @Override
  public synchronized JournalCheckpoint getOrInitCheckpoint(
      LaneKey laneKey, long epoch, Instant now) {
    String key = laneEpochKey(laneKey, epoch);
    return checkpoints.computeIfAbsent(
        key, k -> new JournalCheckpoint(laneKey, epoch, 0L, "GENESIS", false, null, now));
  }

  @Override
  public synchronized String applyOrderedBatch(
      MutationBatch batch, LaneStateSnapshot latestSnapshotIfAvailable, Instant now) {
    String key = laneEpochKey(batch.laneKey(), batch.epoch());
    JournalCheckpoint cp = getOrInitCheckpoint(batch.laneKey(), batch.epoch(), now);

    String batchDedupeKey =
        key + ":" + batch.fromSeq() + "-" + batch.toSeq() + ":" + batch.endHash();
    if (appliedBatchKeys.contains(batchDedupeKey) || batch.toSeq() <= cp.lastAppliedSeq()) {
      return "DUPLICATE";
    }
    // ADR-01: Any unseen batch from an already-sealed old epoch MUST be rejected!
    if (cp.sealed()) {
      return "STALE_POST_SEAL_REJECTED";
    }
    if (batch.fromSeq() != cp.lastAppliedSeq() + 1L) {
      return "GAP_DETECTED";
    }
    if (!cp.lastAppliedHash().equals(batch.priorHash())) {
      return "HASH_MISMATCH";
    }

    appliedBatchKeys.add(batchDedupeKey);
    journalByLaneEpoch.computeIfAbsent(key, k -> new ArrayList<>()).add(batch);
    checkpoints.put(
        key,
        new JournalCheckpoint(
            batch.laneKey(), batch.epoch(), batch.toSeq(), batch.endHash(), false, null, now));

    if (latestSnapshotIfAvailable != null) {
      certifiedSnapshots.put(batch.laneKey(), latestSnapshotIfAvailable);
      for (ReservationSnapshot res : latestSnapshotIfAvailable.reservations().values()) {
        reservations.put(res.reservationId(), res);
        operations.put(res.operationId(), res);
      }
    }

    // Emit integration outbox ONLY after durable journal persistence (never from provisional
    // Redis!)
    for (MutationRecord rec : batch.records()) {
      if (rec.mutationType() == MutationType.RESERVE && rec.reservationId() != null) {
        outbox.add(
            new OutboxEventRecord(
                UUID.randomUUID(),
                "ticketing.inventory.events.v1",
                batch.laneKey().fifoGroupId(),
                "ReservationAccepted",
                rec.reservationId(),
                rec.epoch(),
                rec.sequence(),
                rec.detailJson(),
                now));
      } else if (rec.mutationType() == MutationType.COMMIT && rec.reservationId() != null) {
        outbox.add(
            new OutboxEventRecord(
                UUID.randomUUID(),
                "ticketing.inventory.events.v1",
                batch.laneKey().fifoGroupId(),
                "ReservationCommitted",
                rec.reservationId(),
                rec.epoch(),
                rec.sequence(),
                rec.detailJson(),
                now));
      } else if (rec.mutationType() == MutationType.RELEASE && rec.reservationId() != null) {
        outbox.add(
            new OutboxEventRecord(
                UUID.randomUUID(),
                "ticketing.inventory.events.v1",
                batch.laneKey().fifoGroupId(),
                "ReservationReleased",
                rec.reservationId(),
                rec.epoch(),
                rec.sequence(),
                rec.detailJson(),
                now));
      }
    }
    return "APPLIED";
  }

  @Override
  public synchronized JournalCheckpoint applySeal(SealMarker seal, Instant now) {
    String key = laneEpochKey(seal.laneKey(), seal.oldEpoch());
    JournalCheckpoint cp = getOrInitCheckpoint(seal.laneKey(), seal.oldEpoch(), now);
    if (cp.sealed()) {
      return cp;
    }
    JournalCheckpoint sealed =
        new JournalCheckpoint(
            cp.laneKey(),
            cp.epoch(),
            cp.lastAppliedSeq(),
            cp.lastAppliedHash(),
            true,
            cp.lastAppliedSeq(),
            now);
    checkpoints.put(key, sealed);
    return sealed;
  }

  @Override
  public synchronized void stagePoisonMessage(PoisonRecord poison) {
    poisonStaging.computeIfAbsent(poison.laneKey(), k -> new ArrayList<>()).add(poison);
  }

  @Override
  public synchronized List<PoisonRecord> listPoisonMessages(LaneKey laneKey) {
    return List.copyOf(poisonStaging.getOrDefault(laneKey, List.of()));
  }

  @Override
  public synchronized List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch) {
    return List.copyOf(journalByLaneEpoch.getOrDefault(laneEpochKey(laneKey, epoch), List.of()));
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId) {
    return Optional.ofNullable(reservations.get(reservationId));
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledOperation(String operationId) {
    return Optional.ofNullable(operations.get(operationId));
  }

  @Override
  public List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId) {
    return reservations.values().stream()
        .filter(r -> r.performanceId().equals(performanceId))
        .sorted(Comparator.comparing(ReservationSnapshot::acceptedAt))
        .toList();
  }

  @Override
  public synchronized List<OutboxEventRecord> listOutboxEvents() {
    return List.copyOf(outbox);
  }

  @Override
  public void saveTransfer(EscrowTransfer transfer) {
    transfers.put(transfer.transferId(), transfer);
  }

  @Override
  public Optional<EscrowTransfer> findTransfer(UUID transferId) {
    return Optional.ofNullable(transfers.get(transferId));
  }

  private static String laneEpochKey(LaneKey key, long epoch) {
    return key.fifoGroupId() + ":e" + epoch;
  }
}
