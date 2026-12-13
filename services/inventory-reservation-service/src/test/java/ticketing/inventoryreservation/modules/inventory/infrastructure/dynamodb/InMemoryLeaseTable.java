package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Per-lane conditional CAS lease table mirroring {@link DynamoDbLeaseStore} semantics for
 * {@code @Profile("test")} execution with zero global synchronization.
 */
final class InMemoryLeaseTable {
  private final Map<LaneKey, ReentrantLock> locks = new ConcurrentHashMap<>();
  private final Map<LaneKey, LaneLease> leases = new ConcurrentHashMap<>();

  void forceReplaceLease(LaneLease replacement) {
    ReentrantLock lock = lockFor(replacement.laneKey());
    lock.lock();
    try {
      leases.put(replacement.laneKey(), replacement);
    } finally {
      lock.unlock();
    }
  }

  LaneLease acquireInitialLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds) {
    return acquireInitialLease(laneKey, ownerInstanceId, "", now, leaseSeconds);
  }

  LaneLease acquireInitialLease(
      LaneKey laneKey,
      String ownerInstanceId,
      String ownerEndpoint,
      Instant now,
      int leaseSeconds) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      LaneLease current = leases.get(laneKey);
      if (current != null) {
        if (current.state() == LaneLifecycleState.ACTIVE
            && ownerInstanceId.equals(current.ownerInstanceId())
            && now.isBefore(current.leaseNotAfter())) {
          return current;
        }
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
            "Cannot acquire initial lease over existing lane state "
                + current.state()
                + " owned by "
                + current.ownerInstanceId());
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
      leases.put(laneKey, fresh);
      return fresh;
    } finally {
      lock.unlock();
    }
  }

  Optional<LaneLease> findLeaseFresh(LaneKey laneKey) {
    return Optional.ofNullable(leases.get(laneKey));
  }

  List<LaneLease> listAllLeases() {
    return List.copyOf(leases.values());
  }

  Optional<LaneLease> renewOwnedLease(LaneLease currentLease, Instant now, int leaseSeconds) {
    ReentrantLock lock = lockFor(currentLease.laneKey());
    lock.lock();
    try {
      LaneLease stored = leases.get(currentLease.laneKey());
      if (stored == null
          || stored.epoch() != currentLease.epoch()
          || stored.version() != currentLease.version()
          || !stored.ownerInstanceId().equals(currentLease.ownerInstanceId())
          || stored.state() != LaneLifecycleState.ACTIVE
          || !now.isBefore(stored.leaseNotAfter())) {
        return Optional.empty();
      }
      LaneLease renewed =
          new LaneLease(
              stored.laneKey(),
              stored.epoch(),
              stored.ownerInstanceId(),
              LaneLifecycleState.ACTIVE,
              now.plusSeconds(leaseSeconds),
              stored.version() + 1L,
              stored.ownerEndpoint());
      leases.put(stored.laneKey(), renewed);
      return Optional.of(renewed);
    } finally {
      lock.unlock();
    }
  }

  boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      LaneLease cur = leases.get(laneKey);
      if (cur == null) {
        return false;
      }
      if (cur.state() == LaneLifecycleState.CANCELLED) {
        return nextState == LaneLifecycleState.CANCELLED;
      }
      if (cur.epoch() != expectedEpoch
          || cur.version() != expectedVersion
          || cur.state() != expectedCurrentState) {
        return false;
      }
      leases.put(
          laneKey,
          new LaneLease(
              cur.laneKey(),
              cur.epoch(),
              cur.ownerInstanceId(),
              nextState,
              cur.leaseNotAfter(),
              cur.version() + 1L,
              cur.ownerEndpoint()));
      return true;
    } finally {
      lock.unlock();
    }
  }

  boolean claimOrAdvanceRecoveryState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      String recoveryOwnerInstanceId,
      String recoveryOwnerEndpoint,
      Instant now,
      int recoveryLeaseSeconds) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      LaneLease cur = leases.get(laneKey);
      if (cur == null
          || cur.state() == LaneLifecycleState.CANCELLED
          || cur.epoch() != expectedEpoch
          || cur.version() != expectedVersion
          || cur.state() != expectedCurrentState) {
        return false;
      }
      boolean isInitialClaim =
          expectedCurrentState == LaneLifecycleState.FENCING
              && nextState == LaneLifecycleState.SEALING;
      boolean ownerMatches = recoveryOwnerInstanceId.equals(cur.ownerInstanceId());
      boolean takeoverExpired =
          !isInitialClaim && !ownerMatches && !now.isBefore(cur.leaseNotAfter());
      if (!isInitialClaim && !ownerMatches && !takeoverExpired) {
        return false;
      }
      leases.put(
          laneKey,
          new LaneLease(
              cur.laneKey(),
              cur.epoch(),
              recoveryOwnerInstanceId,
              nextState,
              now.plusSeconds(Math.max(15, recoveryLeaseSeconds)),
              cur.version() + 1L,
              recoveryOwnerEndpoint == null ? "" : recoveryOwnerEndpoint));
      return true;
    } finally {
      lock.unlock();
    }
  }

  LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      Instant now,
      int leaseSeconds) {
    return activateNewEpochLease(
        laneKey, oldEpoch, expectedVersion, newOwnerInstanceId, "", now, leaseSeconds);
  }

  LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      String newOwnerEndpoint,
      Instant now,
      int leaseSeconds) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      LaneLease cur = leases.get(laneKey);
      if (cur == null
          || cur.epoch() != oldEpoch
          || cur.version() != expectedVersion
          || cur.state() != LaneLifecycleState.VERIFYING
          || !newOwnerInstanceId.equals(cur.ownerInstanceId())) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
            "Conditional epoch activation failed for " + laneKey);
      }
      LaneLease next =
          new LaneLease(
              laneKey,
              oldEpoch + 1L,
              newOwnerInstanceId,
              LaneLifecycleState.ACTIVE,
              now.plusSeconds(leaseSeconds),
              expectedVersion + 1L,
              newOwnerEndpoint);
      leases.put(laneKey, next);
      return next;
    } finally {
      lock.unlock();
    }
  }

  private ReentrantLock lockFor(LaneKey laneKey) {
    return locks.computeIfAbsent(laneKey, k -> new ReentrantLock());
  }
}
