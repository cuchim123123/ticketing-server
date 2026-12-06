package ticketing.inventoryreservation.modules.inventory.infrastructure.ownership;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

/**
 * Enforces process-incarnation distributed lane ownership, clock-skew-safe lease bounds,
 * conditional heartbeat renewal, and fail-closed fencing invalidation.
 */
public final class LeaseOwnershipCoordinator implements LaneOwnershipPort {
  public static final Duration DEFAULT_CLOCK_SKEW_MARGIN = Duration.ofSeconds(2);
  public static final long DEFAULT_LOCAL_CACHE_TTL_NANOS = 100_000_000L; // 100ms

  private final InventoryJournalStorePort journalStore;
  private final String ownerInstanceId;
  private final String ownerEndpoint;
  private final Duration clockSkewMargin;
  private final long localCacheTtlNanos;
  private final ConcurrentHashMap<LaneKey, CachedOwnership> ownedLeases = new ConcurrentHashMap<>();

  private record CachedOwnership(LaneLease lease, long fetchedNanos) {}

  public LeaseOwnershipCoordinator(InventoryJournalStorePort journalStore, String ownerInstanceId) {
    this(
        journalStore,
        ownerInstanceId,
        "",
        DEFAULT_CLOCK_SKEW_MARGIN,
        DEFAULT_LOCAL_CACHE_TTL_NANOS);
  }

  public LeaseOwnershipCoordinator(
      InventoryJournalStorePort journalStore, String ownerInstanceId, String ownerEndpoint) {
    this(
        journalStore,
        ownerInstanceId,
        ownerEndpoint,
        DEFAULT_CLOCK_SKEW_MARGIN,
        DEFAULT_LOCAL_CACHE_TTL_NANOS);
  }

  public LeaseOwnershipCoordinator(
      InventoryJournalStorePort journalStore,
      String ownerInstanceId,
      Duration clockSkewMargin,
      long localCacheTtlNanos) {
    this(journalStore, ownerInstanceId, "", clockSkewMargin, localCacheTtlNanos);
  }

  public LeaseOwnershipCoordinator(
      InventoryJournalStorePort journalStore,
      String ownerInstanceId,
      String ownerEndpoint,
      Duration clockSkewMargin,
      long localCacheTtlNanos) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.ownerInstanceId = Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    if (ownerInstanceId.isBlank()) {
      throw new IllegalArgumentException("ownerInstanceId must not be blank");
    }
    this.ownerEndpoint = ownerEndpoint == null ? "" : ownerEndpoint.trim();
    this.clockSkewMargin = Objects.requireNonNull(clockSkewMargin, "clockSkewMargin required");
    this.localCacheTtlNanos = Math.max(0L, localCacheTtlNanos);
  }

  @Override
  public String ownerInstanceId() {
    return ownerInstanceId;
  }

  @Override
  public String ownerEndpoint() {
    return ownerEndpoint;
  }

  @Override
  public Duration clockSkewMargin() {
    return clockSkewMargin;
  }

  @Override
  public LaneLease acquireInitialLease(LaneKey laneKey, Instant now, int leaseSeconds) {
    LaneLease lease =
        journalStore.acquireInitialLease(
            laneKey, ownerInstanceId, ownerEndpoint, now, leaseSeconds);
    if (!lease.isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin)) {
      ownedLeases.remove(laneKey);
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Lane "
              + laneKey.fifoGroupId()
              + " is owned by another instance or not active: owner="
              + lease.ownerInstanceId()
              + " state="
              + lease.state());
    }
    ownedLeases.put(laneKey, new CachedOwnership(lease, System.nanoTime()));
    return lease;
  }

  @Override
  public LaneLease requireOwnedActiveLease(LaneKey laneKey, Instant now) {
    long nowNanos = System.nanoTime();
    CachedOwnership cached = ownedLeases.get(laneKey);
    if (cached != null
        && localCacheTtlNanos > 0
        && (nowNanos - cached.fetchedNanos()) < localCacheTtlNanos
        && cached.lease().isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin)) {
      return cached.lease();
    }

    Optional<LaneLease> freshOpt = journalStore.findLeaseFresh(laneKey);
    if (freshOpt.isEmpty()
        || !freshOpt.get().isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin)) {
      ownedLeases.remove(laneKey);
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Active lease owned by "
              + ownerInstanceId
              + " unavailable on lane "
              + laneKey.fifoGroupId());
    }
    LaneLease fresh = freshOpt.get();
    ownedLeases.put(laneKey, new CachedOwnership(fresh, nowNanos));
    return fresh;
  }

  @Override
  public boolean verifyOwnedAndValid(LaneKey laneKey, long expectedEpoch, Instant now) {
    // Fast bounded verification when the cached lease is fresh (< localCacheTtlNanos) and well
    // inside safe lease bounds (now < leaseNotAfter - 2*clockSkewMargin). Redis ack_outbox_prefix
    // still atomically checks status==ACTIVE && epoch==expectedEpoch && owner==expectedOwner, and
    // recovery cannot SEAL before leaseNotAfter + clockSkewMargin.
    long nowNanos = System.nanoTime();
    CachedOwnership cached = ownedLeases.get(laneKey);
    if (cached != null
        && localCacheTtlNanos > 0L
        && (nowNanos - cached.fetchedNanos()) < localCacheTtlNanos
        && cached.lease().epoch() == expectedEpoch
        && cached
            .lease()
            .isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin.multipliedBy(2))) {
      return true;
    }

    Optional<LaneLease> freshOpt = journalStore.findLeaseFresh(laneKey);
    if (freshOpt.isEmpty()) {
      ownedLeases.remove(laneKey);
      return false;
    }
    LaneLease fresh = freshOpt.get();
    if (fresh.epoch() != expectedEpoch
        || !fresh.isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin)) {
      ownedLeases.remove(laneKey);
      return false;
    }
    ownedLeases.put(laneKey, new CachedOwnership(fresh, System.nanoTime()));
    return true;
  }

  @Override
  public int renewOwnedActiveLeases(Instant now, int leaseSeconds) {
    int renewed = 0;
    for (LaneKey laneKey : List.copyOf(ownedLeases.keySet())) {
      Optional<LaneLease> freshOpt = journalStore.findLeaseFresh(laneKey);
      if (freshOpt.isEmpty()) {
        ownedLeases.remove(laneKey);
        continue;
      }
      LaneLease current = freshOpt.get();
      if (!current.isOwnedAndValidAt(ownerInstanceId, now, Duration.ZERO)) {
        ownedLeases.remove(laneKey);
        continue;
      }
      Optional<LaneLease> extended = journalStore.renewOwnedLease(current, now, leaseSeconds);
      if (extended.isPresent()) {
        ownedLeases.put(laneKey, new CachedOwnership(extended.get(), System.nanoTime()));
        renewed++;
      } else {
        ownedLeases.remove(laneKey);
      }
    }
    return renewed;
  }

  @Override
  public boolean hasFreshLocalOwnership(LaneKey laneKey, Instant now) {
    CachedOwnership cached = ownedLeases.get(laneKey);
    if (cached == null || localCacheTtlNanos <= 0L) {
      return false;
    }
    return (System.nanoTime() - cached.fetchedNanos()) < localCacheTtlNanos
        && cached.lease().isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin.multipliedBy(2));
  }

  @Override
  public List<LaneLease> locallyOwnedActiveLeases(Instant now) {
    return ownedLeases.values().stream()
        .map(CachedOwnership::lease)
        .filter(l -> l.isOwnedAndValidAt(ownerInstanceId, now, clockSkewMargin))
        .toList();
  }

  @Override
  public void invalidateLocalLease(LaneKey laneKey) {
    ownedLeases.remove(laneKey);
  }
}
