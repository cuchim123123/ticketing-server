package ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReservationLineView;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.AuthorizationLeaseVerifierPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.CallerContextPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.LaneRouter;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * ADR-01 Flash-Sale Reservation Hot Path:
 *
 * <ol>
 *   <li>Deterministic lane assignment {@code hash(performanceId, customerId) % laneCount}.
 *   <li>Ownership and backpressure check via {@link LaneOwnershipPort} & {@link
 *       DurableMutationPublisherPort}.
 *   <li>Single atomic Redis Lua execution persisting stock/quota/limit/guard/idempotency + complete
 *       publishable outbox record (ZERO request lock held across broker network I/O).
 *   <li>Await contiguous durable SQS FIFO prefix ACK via {@link DurableMutationPublisherPort}
 *       (bounded group commit). Return {@code 201 HELD} ONLY after positively acknowledged durable
 *       prefix while ownership remains valid; otherwise {@code 202 PROCESSING}.
 * </ol>
 */
public final class ReserveInventoryHandler {
  private static final long MAX_SERVER_AUTH_LEASE_SECONDS = 15L;

  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final HashPort hashPort;
  private final InventoryIdGenerator idGenerator;
  private final Clock clock;
  private final AuthorizationLeaseVerifierPort leaseVerifier;
  private final CallerContextPort callerContext;

  public ReserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    this(laneEngine, publisher, ownership, hashPort, idGenerator, clock, null, null);
  }

  public ReserveInventoryHandler(
      InventoryLaneEnginePort laneEngine,
      DurableMutationPublisherPort publisher,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      InventoryIdGenerator idGenerator,
      Clock clock,
      AuthorizationLeaseVerifierPort leaseVerifier,
      CallerContextPort callerContext) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.leaseVerifier = leaseVerifier;
    this.callerContext = callerContext;
  }

  public ReserveInventoryResult execute(ReserveInventoryCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant opNow = clock.instant();
    ResolvedAuth resolvedAuth = resolveAuthoritativeAuth(command, opNow);
    Instant authoritativeAuthExpiry = resolvedAuth.expiresAt();
    int laneCount = laneEngine.configuredLaneCount(command.performanceId());
    if (laneCount <= 0) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Performance inventory is not initialized: " + command.performanceId());
    }
    LaneKey laneKey =
        LaneRouter.assignLane(command.performanceId(), command.customerId(), laneCount);
    String scopedIdemKey = command.customerId() + ":RESERVE:" + command.idempotencyKey().trim();
    String fingerprint = canonicalFingerprint(command);
    String operationId = "OP-" + hashPort.sha256Hex(scopedIdemKey).substring(0, 24);
    UUID candidateReservationId = idGenerator.nextId();

    LaneLease activeLease = ownership.requireOwnedActiveLease(laneKey, opNow);
    publisher.checkBackpressure(laneKey);

    LuaReserveExecution exec =
        laneEngine.executeReserveAndFreeze(
            laneKey,
            activeLease,
            command.customerId(),
            command.campaignId(),
            scopedIdemKey,
            fingerprint,
            operationId,
            candidateReservationId,
            command.items(),
            authoritativeAuthExpiry,
            command.permitBindingKey(),
            command.permitExpiresAt(),
            resolvedAuth.verifiedGroups(),
            opNow);

    ReservationSnapshot reservation = exec.reservation();
    if (exec.alreadyAcked()) {
      // Idempotent replay of an already-acknowledged reservation returns its original frozen
      // deadline without creating a new hold or resetting checkoutDeadline.
      ReserveOutcome replayOutcome =
          reservation.status() == ReservationStatus.PROVISIONAL
              ? ReserveOutcome.PROCESSING
              : ReserveOutcome.HELD;
      return toResult(replayOutcome, exec.replayed(), reservation);
    }

    DurablePublishOutcome publishOutcome =
        publisher.awaitDurablePrefix(laneKey, activeLease, exec.sequence(), clock.instant());
    if (publishOutcome.acknowledged()) {
      return toResult(ReserveOutcome.HELD, exec.replayed(), reservation);
    }
    return toResult(ReserveOutcome.PROCESSING, exec.replayed(), reservation);
  }

  private record ResolvedAuth(Instant expiresAt, Set<String> verifiedGroups) {}

  private ResolvedAuth resolveAuthoritativeAuth(ReserveInventoryCommand command, Instant now) {
    if (command.authorizationLeaseJwt() != null && !command.authorizationLeaseJwt().isBlank()) {
      if (leaseVerifier == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
            "Authorization lease verifier is not configured");
      }
      var leaseOpt =
          leaseVerifier.verifyAuthorizationLease(command.authorizationLeaseJwt().trim(), now);
      if (leaseOpt.isEmpty() || !command.customerId().equals(leaseOpt.get().userId())) {
        throw new InventoryDomainException(
            InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
            "Invalid, expired, or mismatched RS256 authorization lease");
      }
      AuthenticatedCaller lease = leaseOpt.get();
      validateLeaseClaims(lease, command.campaignId());
      Instant leaseExp = lease.tokenExpiresAt();
      Instant maxAllowed = now.plusSeconds(MAX_SERVER_AUTH_LEASE_SECONDS);
      Instant bound = (leaseExp != null && leaseExp.isBefore(maxAllowed)) ? leaseExp : maxAllowed;
      return new ResolvedAuth(bound, lease.groups());
    }

    AuthenticatedCaller caller =
        command.caller() != null
            ? command.caller()
            : (callerContext != null ? callerContext.currentCaller().orElse(null) : null);
    if (caller == null) {
      return new ResolvedAuth(command.authLeaseExpiresAt(), Set.of());
    }
    validateLeaseClaims(caller, command.campaignId());
    // Never trust arbitrary client-supplied future deadlines: bound strictly to server-verified
    // token expiry and max 15s ADR-005 authorization lease ceiling.
    Instant serverBound = now.plusSeconds(MAX_SERVER_AUTH_LEASE_SECONDS);
    if (caller.tokenExpiresAt() != null
        && caller.tokenExpiresAt().isAfter(Instant.EPOCH)
        && caller.tokenExpiresAt().isBefore(serverBound)) {
      serverBound = caller.tokenExpiresAt();
    }
    if (command.authLeaseExpiresAt() != null
        && command.authLeaseExpiresAt().isBefore(serverBound)) {
      return new ResolvedAuth(command.authLeaseExpiresAt(), caller.groups());
    }
    return new ResolvedAuth(serverBound, caller.groups());
  }

  private static void validateLeaseClaims(AuthenticatedCaller caller, UUID campaignId) {
    if (caller.leaseCampaignId() != null && !campaignId.equals(caller.leaseCampaignId())) {
      throw new InventoryDomainException(
          InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
          "Authorization lease campaign mismatch for campaign " + campaignId);
    }
    if (caller.leaseScope() != null
        && !caller.leaseScope().isBlank()
        && !"RESERVE".equalsIgnoreCase(caller.leaseScope())
        && !"INVENTORY_RESERVE".equalsIgnoreCase(caller.leaseScope())
        && !"reserve:write".equalsIgnoreCase(caller.leaseScope())) {
      throw new InventoryDomainException(
          InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
          "Authorization lease scope does not permit inventory reservation");
    }
  }

  private String canonicalFingerprint(ReserveInventoryCommand command) {
    String itemsKey =
        command.items().stream()
            .sorted(
                Comparator.comparing(RequestedItem::offerId)
                    .thenComparingLong(RequestedItem::offerVersion)
                    .thenComparingInt(RequestedItem::quantity))
            .map(i -> i.offerId() + "@" + i.offerVersion() + "x" + i.quantity())
            .collect(Collectors.joining(","));
    return hashPort.sha256Hex(
        command.customerId()
            + "|"
            + command.campaignId()
            + "|"
            + command.performanceId()
            + "|"
            + itemsKey);
  }

  private static ReserveInventoryResult toResult(
      ReserveOutcome outcome, boolean replayed, ReservationSnapshot r) {
    var lineViews =
        r.lines().stream()
            .map(
                l ->
                    new ReservationLineView(
                        l.offerId(),
                        l.categoryId(),
                        l.quantity(),
                        l.unitPriceMinorUnits(),
                        l.currency(),
                        l.sourceType().name()))
            .toList();
    return new ReserveInventoryResult(
        outcome,
        replayed,
        r.reservationId(),
        r.operationId(),
        r.laneId(),
        r.epoch(),
        r.sequence(),
        r.acceptedAt(),
        r.checkoutDeadline(),
        lineViews);
  }
}
