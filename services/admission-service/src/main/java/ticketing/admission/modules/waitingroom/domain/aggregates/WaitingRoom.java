package ticketing.admission.modules.waitingroom.domain.aggregates;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.RoomStatus;

public final class WaitingRoom {
  private final UUID campaignId;
  private final QueueOrderPolicy queueOrderPolicy;
  private final Instant prequeueOpensAt;
  private final Instant salesStartsAt;
  private final Instant salesEndsAt;
  private final int permitTtlSeconds;
  private RoomStatus status;
  private boolean cohortFrozen;
  private String freezeSeedHex;
  private Instant frozenAt;
  private long servedPosition;
  private long nextRank;
  private long effectiveRevision;
  private final String visibility;
  private final Set<String> eligibleGroupIds;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  public WaitingRoom(
      UUID campaignId,
      QueueOrderPolicy queueOrderPolicy,
      Instant prequeueOpensAt,
      Instant salesStartsAt,
      Instant salesEndsAt,
      int permitTtlSeconds,
      RoomStatus status,
      boolean cohortFrozen,
      String freezeSeedHex,
      Instant frozenAt,
      long servedPosition,
      long nextRank,
      long effectiveRevision,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this(
        campaignId,
        queueOrderPolicy,
        prequeueOpensAt,
        salesStartsAt,
        salesEndsAt,
        permitTtlSeconds,
        status,
        cohortFrozen,
        freezeSeedHex,
        frozenAt,
        servedPosition,
        nextRank,
        effectiveRevision,
        "PUBLIC",
        Set.of(),
        version,
        createdAt,
        updatedAt);
  }

  public WaitingRoom(
      UUID campaignId,
      QueueOrderPolicy queueOrderPolicy,
      Instant prequeueOpensAt,
      Instant salesStartsAt,
      Instant salesEndsAt,
      int permitTtlSeconds,
      RoomStatus status,
      boolean cohortFrozen,
      String freezeSeedHex,
      Instant frozenAt,
      long servedPosition,
      long nextRank,
      long effectiveRevision,
      String visibility,
      Set<String> eligibleGroupIds,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.campaignId = Objects.requireNonNull(campaignId, "campaignId required");
    this.queueOrderPolicy = Objects.requireNonNull(queueOrderPolicy, "queueOrderPolicy required");
    this.prequeueOpensAt = prequeueOpensAt;
    this.salesStartsAt = Objects.requireNonNull(salesStartsAt, "salesStartsAt required");
    this.salesEndsAt = Objects.requireNonNull(salesEndsAt, "salesEndsAt required");
    this.permitTtlSeconds = permitTtlSeconds;
    this.status = Objects.requireNonNull(status, "status required");
    this.cohortFrozen = cohortFrozen;
    this.freezeSeedHex = freezeSeedHex;
    this.frozenAt = frozenAt;
    this.servedPosition = servedPosition;
    this.nextRank = Math.max(0L, nextRank);
    this.effectiveRevision = effectiveRevision;
    this.visibility =
        (visibility == null || visibility.isBlank())
            ? "PUBLIC"
            : visibility.trim().toUpperCase(java.util.Locale.ROOT);
    this.eligibleGroupIds = eligibleGroupIds == null ? Set.of() : Set.copyOf(eligibleGroupIds);
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public static WaitingRoom createOpen(
      UUID campaignId,
      QueueOrderPolicy policy,
      Instant prequeueOpensAt,
      Instant salesStartsAt,
      Instant salesEndsAt,
      int permitTtlSeconds,
      Instant now) {
    return createOpen(
        campaignId,
        policy,
        prequeueOpensAt,
        salesStartsAt,
        salesEndsAt,
        permitTtlSeconds,
        "PUBLIC",
        Set.of(),
        now);
  }

  public static WaitingRoom createOpen(
      UUID campaignId,
      QueueOrderPolicy policy,
      Instant prequeueOpensAt,
      Instant salesStartsAt,
      Instant salesEndsAt,
      int permitTtlSeconds,
      String visibility,
      Set<String> eligibleGroupIds,
      Instant now) {
    if (!salesStartsAt.isBefore(salesEndsAt)) {
      throw new AdmissionDomainException(
          "INVALID_WINDOW", "salesStartsAt must precede salesEndsAt");
    }
    return new WaitingRoom(
        campaignId,
        policy,
        prequeueOpensAt,
        salesStartsAt,
        salesEndsAt,
        permitTtlSeconds <= 0 ? 120 : permitTtlSeconds,
        RoomStatus.OPEN,
        false,
        null,
        null,
        0L,
        0L,
        1L,
        visibility,
        eligibleGroupIds,
        0L,
        now,
        now);
  }

  public String visibility() {
    return visibility;
  }

  public Set<String> eligibleGroupIds() {
    return eligibleGroupIds;
  }

  public boolean isCustomerEligible(Set<String> callerGroupIds) {
    if (!"RESTRICTED".equalsIgnoreCase(visibility)) {
      return true;
    }
    if (eligibleGroupIds.isEmpty() || callerGroupIds == null || callerGroupIds.isEmpty()) {
      return false;
    }
    for (String g : callerGroupIds) {
      if (eligibleGroupIds.contains(g)) {
        return true;
      }
    }
    return false;
  }

  /**
   * ADR-03: Persists a single immutable CSPRNG seed ONCE; resumable freeze never replaces the seed.
   */
  public String ensureFreezeSeed(String candidateSeedHex, Instant now) {
    if (this.freezeSeedHex == null || this.freezeSeedHex.isBlank()) {
      this.freezeSeedHex = Objects.requireNonNull(candidateSeedHex, "seed required");
      this.updatedAt = now;
    }
    return this.freezeSeedHex;
  }

  public void markCohortFrozen(Instant now) {
    if (!this.cohortFrozen) {
      this.cohortFrozen = true;
      this.frozenAt = now;
      this.updatedAt = now;
    }
  }

  public void advanceServedPosition(long count, Instant now) {
    this.servedPosition += count;
    this.updatedAt = now;
  }

  public long allocateNextRank(Instant now) {
    this.nextRank = this.nextRank + 1L;
    this.updatedAt = now;
    return this.nextRank;
  }

  public void syncNextRankAtLeast(long rank, Instant now) {
    if (rank > this.nextRank) {
      this.nextRank = rank;
      this.updatedAt = now;
    }
  }

  public long nextRank() {
    return nextRank;
  }

  public void pause(Instant now) {
    if (this.status == RoomStatus.OPEN) {
      this.status = RoomStatus.PAUSED;
      this.updatedAt = now;
    }
  }

  public void resume(Instant now) {
    if (this.status == RoomStatus.PAUSED) {
      this.status = RoomStatus.OPEN;
      this.updatedAt = now;
    }
  }

  public void closeTerminally(Instant now) {
    this.status = RoomStatus.CLOSED;
    this.updatedAt = now;
  }

  public Instant computePermitExpiry(Instant now) {
    Instant candidate = now.plusSeconds(permitTtlSeconds);
    return candidate.isAfter(salesEndsAt) ? salesEndsAt : candidate;
  }

  public UUID campaignId() {
    return campaignId;
  }

  public QueueOrderPolicy queueOrderPolicy() {
    return queueOrderPolicy;
  }

  public Instant prequeueOpensAt() {
    return prequeueOpensAt;
  }

  public Instant salesStartsAt() {
    return salesStartsAt;
  }

  public Instant salesEndsAt() {
    return salesEndsAt;
  }

  public int permitTtlSeconds() {
    return permitTtlSeconds;
  }

  public RoomStatus status() {
    return status;
  }

  public boolean cohortFrozen() {
    return cohortFrozen;
  }

  public String freezeSeedHex() {
    return freezeSeedHex;
  }

  public Instant frozenAt() {
    return frozenAt;
  }

  public long servedPosition() {
    return servedPosition;
  }

  public long effectiveRevision() {
    return effectiveRevision;
  }

  public long version() {
    return version;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
