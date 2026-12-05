package ticketing.payment.modules.payment.domain.aggregates;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.entities.RefundOperation;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.CollectionStatus;
import ticketing.payment.modules.payment.domain.valueobjects.InitiationGateStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentSessionId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;
import ticketing.payment.modules.payment.domain.valueobjects.RefundOperationId;

public final class PaymentSession {
  private final PaymentSessionId id;
  private final UUID bookingId;
  private final UUID performanceId;
  private final UUID customerId;
  private final PaymentMoney amount;
  private final Instant checkoutDeadline;
  private InitiationGateStatus initiationGateStatus;
  private CollectionStatus collectionStatus;
  private ProviderCode activeProviderCode;
  private ProviderCode collectedProviderCode;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;
  private final List<PaymentAttempt> attempts;

  private PaymentSession(
      PaymentSessionId id,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      PaymentMoney amount,
      Instant checkoutDeadline,
      InitiationGateStatus initiationGateStatus,
      CollectionStatus collectionStatus,
      ProviderCode activeProviderCode,
      ProviderCode collectedProviderCode,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<PaymentAttempt> attempts) {
    this.id = Objects.requireNonNull(id, "id required");
    this.bookingId = Objects.requireNonNull(bookingId, "bookingId required");
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.customerId = Objects.requireNonNull(customerId, "customerId required");
    this.amount = Objects.requireNonNull(amount, "amount required");
    this.checkoutDeadline = checkoutDeadline;
    this.initiationGateStatus =
        Objects.requireNonNull(initiationGateStatus, "initiationGateStatus required");
    this.collectionStatus = Objects.requireNonNull(collectionStatus, "collectionStatus required");
    this.activeProviderCode = activeProviderCode;
    this.collectedProviderCode = collectedProviderCode;
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
    this.attempts = new ArrayList<>(Objects.requireNonNull(attempts, "attempts required"));
  }

  public static PaymentSession open(
      PaymentSessionId id,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      PaymentMoney amount,
      Instant now) {
    return open(id, bookingId, performanceId, customerId, amount, null, now);
  }

  public static PaymentSession open(
      PaymentSessionId id,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      PaymentMoney amount,
      Instant checkoutDeadline,
      Instant now) {
    return new PaymentSession(
        id,
        bookingId,
        performanceId,
        customerId,
        amount,
        checkoutDeadline,
        InitiationGateStatus.OPEN,
        CollectionStatus.NOT_COLLECTED,
        null,
        null,
        0L,
        now,
        now,
        List.of());
  }

  public static PaymentSession reconstitute(
      PaymentSessionId id,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      PaymentMoney amount,
      InitiationGateStatus initiationGateStatus,
      CollectionStatus collectionStatus,
      ProviderCode activeProviderCode,
      ProviderCode collectedProviderCode,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<PaymentAttempt> attempts) {
    return reconstitute(
        id,
        bookingId,
        performanceId,
        customerId,
        amount,
        null,
        initiationGateStatus,
        collectionStatus,
        activeProviderCode,
        collectedProviderCode,
        version,
        createdAt,
        updatedAt,
        attempts);
  }

  public static PaymentSession reconstitute(
      PaymentSessionId id,
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      PaymentMoney amount,
      Instant checkoutDeadline,
      InitiationGateStatus initiationGateStatus,
      CollectionStatus collectionStatus,
      ProviderCode activeProviderCode,
      ProviderCode collectedProviderCode,
      long version,
      Instant createdAt,
      Instant updatedAt,
      List<PaymentAttempt> attempts) {
    return new PaymentSession(
        id,
        bookingId,
        performanceId,
        customerId,
        amount,
        checkoutDeadline,
        initiationGateStatus,
        collectionStatus,
        activeProviderCode,
        collectedProviderCode,
        version,
        createdAt,
        updatedAt,
        attempts);
  }

  public PaymentAttempt registerAttempt(
      PaymentAttemptId attemptId,
      PaymentProviderCapabilities providerCapabilities,
      String idempotencyKey,
      Instant now) {
    Objects.requireNonNull(providerCapabilities, "providerCapabilities required");
    Objects.requireNonNull(now, "now required");
    if (initiationGateStatus != InitiationGateStatus.OPEN) {
      throw new PaymentDomainException(
          "Cannot register payment attempt when initiation gate is CLOSED");
    }
    if (checkoutDeadline != null && !now.isBefore(checkoutDeadline)) {
      throw new PaymentDomainException(
          "Cannot register payment attempt: checkout deadline has expired");
    }
    if (collectionStatus == CollectionStatus.COLLECTED) {
      throw new PaymentDomainException(
          "Cannot register payment attempt: session already COLLECTED");
    }
    if (!providerCapabilities.enabled()) {
      throw new PaymentDomainException(
          "Provider " + providerCapabilities.providerCode().value() + " is disabled");
    }
    if (!providerCapabilities.supportsCurrency(amount.currency())) {
      throw new PaymentDomainException(
          "Provider "
              + providerCapabilities.providerCode().value()
              + " does not support currency "
              + amount.currency());
    }
    // INV-013 & ADR-001: At most one unresolved attempt; never switch providers while unresolved!
    Optional<PaymentAttempt> unresolved =
        attempts.stream().filter(PaymentAttempt::isUnresolved).findFirst();
    if (unresolved.isPresent()) {
      throw new PaymentDomainException(
          "INV-013/ADR-001: Unresolved attempt already exists on provider "
              + unresolved.get().providerCode().value()
              + "; cannot initiate or switch providers until resolved");
    }
    int nextNumber = attempts.size() + 1;
    PaymentAttempt created =
        PaymentAttempt.register(
            attemptId, providerCapabilities.providerCode(), nextNumber, idempotencyKey, now);
    attempts.add(created);
    this.activeProviderCode = providerCapabilities.providerCode();
    this.collectionStatus = CollectionStatus.UNRESOLVED;
    this.updatedAt = now;
    return created;
  }

  public boolean recordProviderOutcome(
      PaymentAttemptId attemptId,
      ProviderCode sourceProviderCode,
      ProviderOutcomeClassification outcome,
      String providerReference,
      String reason,
      Instant now) {
    return recordProviderOutcome(
        attemptId,
        sourceProviderCode,
        outcome,
        providerReference,
        reason,
        this.initiationGateStatus == InitiationGateStatus.CLOSED,
        now);
  }

  /**
   * Records an authoritative provider outcome. Quarantines ONLY when inventory release was already
   * authorized ({@code releaseAlreadyAuthorized}) or a distinct attempt already collected funds
   * (double charge), preserving CV-25 late-collection recovery prior to release authorization.
   */
  public boolean recordProviderOutcome(
      PaymentAttemptId attemptId,
      ProviderCode sourceProviderCode,
      ProviderOutcomeClassification outcome,
      String providerReference,
      String reason,
      boolean releaseAlreadyAuthorized,
      Instant now) {
    PaymentAttempt attempt =
        attempts.stream()
            .filter(a -> a.id().equals(attemptId))
            .findFirst()
            .orElseThrow(
                () -> new PaymentDomainException("Attempt not found: " + attemptId.value()));
    if (!attempt.providerCode().equals(sourceProviderCode)) {
      throw new PaymentDomainException(
          "ADR-001: Attempt belongs to provider "
              + attempt.providerCode().value()
              + ", cannot reconcile using "
              + sourceProviderCode.value());
    }
    attempt.recordOutcome(outcome, providerReference, reason, now);
    boolean requiresQuarantine = false;
    if (attempt.status() == AttemptStatus.CONFIRMED_COLLECTED) {
      boolean alreadyCollectedOnAnotherAttempt =
          this.collectionStatus == CollectionStatus.COLLECTED
              && attempts.stream()
                      .filter(a -> a.status() == AttemptStatus.CONFIRMED_COLLECTED)
                      .count()
                  > 1;
      if (releaseAlreadyAuthorized || alreadyCollectedOnAnotherAttempt) {
        requiresQuarantine = true;
      }
      this.collectionStatus = CollectionStatus.COLLECTED;
      if (this.collectedProviderCode == null) {
        this.collectedProviderCode = attempt.providerCode();
      }
      this.activeProviderCode = null;
    } else if (attempts.stream().anyMatch(PaymentAttempt::isUnresolved)) {
      if (this.collectionStatus != CollectionStatus.COLLECTED) {
        this.collectionStatus = CollectionStatus.UNRESOLVED;
      }
    } else if (this.collectionStatus != CollectionStatus.COLLECTED) {
      this.collectionStatus = CollectionStatus.NOT_COLLECTED;
      this.activeProviderCode = null;
    }
    this.updatedAt = Objects.requireNonNull(now, "now required");
    return requiresQuarantine;
  }

  public void closeInitiationGate(Instant now) {
    this.initiationGateStatus = InitiationGateStatus.CLOSED;
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public boolean isSafeForUnpaidRelease() {
    // INV-012: Safe unpaid release requires CLOSED initiation gate, NOT collected,
    // and EVERY recorded attempt proven definitively non-collectible.
    return initiationGateStatus == InitiationGateStatus.CLOSED
        && collectionStatus != CollectionStatus.COLLECTED
        && attempts.stream().allMatch(PaymentAttempt::isDefinitivelyNonCollectible);
  }

  public RefundOperation requestRefund(
      RefundOperationId refundId,
      PaymentMoney refundAmount,
      PaymentProviderCapabilities providerCapabilities,
      String reason,
      String idempotencyKey,
      Instant now) {
    if (collectionStatus != CollectionStatus.COLLECTED || collectedProviderCode == null) {
      throw new PaymentDomainException("Cannot refund session that has not been COLLECTED");
    }
    return RefundOperation.request(
        refundId,
        collectedProviderCode,
        amount,
        refundAmount,
        providerCapabilities,
        reason,
        idempotencyKey,
        now);
  }

  public PaymentSessionId id() {
    return id;
  }

  public UUID bookingId() {
    return bookingId;
  }

  public UUID performanceId() {
    return performanceId;
  }

  public UUID customerId() {
    return customerId;
  }

  public PaymentMoney amount() {
    return amount;
  }

  public Instant checkoutDeadline() {
    return checkoutDeadline;
  }

  public InitiationGateStatus initiationGateStatus() {
    return initiationGateStatus;
  }

  public CollectionStatus collectionStatus() {
    return collectionStatus;
  }

  public ProviderCode activeProviderCode() {
    return activeProviderCode;
  }

  public ProviderCode collectedProviderCode() {
    return collectedProviderCode;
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

  public List<PaymentAttempt> attempts() {
    return List.copyOf(attempts);
  }
}
