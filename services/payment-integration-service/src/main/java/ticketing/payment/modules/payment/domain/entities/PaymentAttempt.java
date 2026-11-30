package ticketing.payment.modules.payment.domain.entities;

import java.time.Instant;
import java.util.Objects;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;

public final class PaymentAttempt {
  private final PaymentAttemptId id;
  private final ProviderCode providerCode;
  private final int attemptNumber;
  private final String idempotencyKey;
  private String providerReference;
  private AttemptStatus status;
  private String failureReason;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  private PaymentAttempt(
      PaymentAttemptId id,
      ProviderCode providerCode,
      int attemptNumber,
      String idempotencyKey,
      String providerReference,
      AttemptStatus status,
      String failureReason,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id required");
    this.providerCode = Objects.requireNonNull(providerCode, "providerCode required");
    if (attemptNumber < 1) {
      throw new PaymentDomainException("attemptNumber must be >= 1");
    }
    this.attemptNumber = attemptNumber;
    if (idempotencyKey == null || idempotencyKey.isBlank()) {
      throw new PaymentDomainException("idempotencyKey is required");
    }
    this.idempotencyKey = idempotencyKey;
    this.providerReference = providerReference;
    this.status = Objects.requireNonNull(status, "status required");
    this.failureReason = failureReason;
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public static PaymentAttempt register(
      PaymentAttemptId id,
      ProviderCode providerCode,
      int attemptNumber,
      String idempotencyKey,
      Instant now) {
    return new PaymentAttempt(
        id,
        providerCode,
        attemptNumber,
        idempotencyKey,
        null,
        AttemptStatus.REGISTERED,
        null,
        0L,
        now,
        now);
  }

  public static PaymentAttempt reconstitute(
      PaymentAttemptId id,
      ProviderCode providerCode,
      int attemptNumber,
      String idempotencyKey,
      String providerReference,
      AttemptStatus status,
      String failureReason,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    return new PaymentAttempt(
        id,
        providerCode,
        attemptNumber,
        idempotencyKey,
        providerReference,
        status,
        failureReason,
        version,
        createdAt,
        updatedAt);
  }

  public void markDispatching(Instant now) {
    if (status != AttemptStatus.REGISTERED) {
      throw new PaymentDomainException("Cannot transition to DISPATCHING from " + status);
    }
    this.status = AttemptStatus.DISPATCHING;
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public void recordOutcome(
      ProviderOutcomeClassification outcome,
      String observedProviderRef,
      String reason,
      Instant now) {
    Objects.requireNonNull(outcome, "outcome required");
    if (observedProviderRef != null && !observedProviderRef.isBlank()) {
      this.providerReference = observedProviderRef;
    }
    if (status == AttemptStatus.CONFIRMED_COLLECTED) {
      if (outcome == ProviderOutcomeClassification.CONFIRMED_COLLECTED) {
        this.updatedAt = Objects.requireNonNull(now, "now required");
        return;
      }
      throw new PaymentDomainException(
          "INV-008: Confirmed collected attempt cannot revert to " + outcome);
    }
    switch (outcome) {
      case CONFIRMED_COLLECTED -> this.status = AttemptStatus.CONFIRMED_COLLECTED;
      case PENDING -> {
        if (!status.isDefinitivelyNonCollectible()) {
          this.status = AttemptStatus.PENDING;
        }
      }
      case UNKNOWN_OR_NOT_FOUND -> {
        // INV-012: NOT_FOUND / timeout / ambiguous outcome MUST remain unresolved (UNKNOWN),
        // never treated as definitively non-collectible!
        if (!status.isDefinitivelyNonCollectible()) {
          this.status = AttemptStatus.UNKNOWN;
        }
      }
      case DEFINITIVELY_FAILED -> {
        this.status = AttemptStatus.DEFINITIVELY_FAILED;
        this.failureReason = reason;
      }
      case DEFINITIVELY_CANCELLED -> {
        this.status = AttemptStatus.DEFINITIVELY_CANCELLED;
        this.failureReason = reason;
      }
      case EXPIRED_UNCOLLECTIBLE -> {
        this.status = AttemptStatus.EXPIRED_UNCOLLECTIBLE;
        this.failureReason = reason;
      }
    }
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public boolean isUnresolved() {
    return status.isUnresolved();
  }

  public boolean isDefinitivelyNonCollectible() {
    return status.isDefinitivelyNonCollectible();
  }

  public PaymentAttemptId id() {
    return id;
  }

  public ProviderCode providerCode() {
    return providerCode;
  }

  public int attemptNumber() {
    return attemptNumber;
  }

  public String idempotencyKey() {
    return idempotencyKey;
  }

  public String providerReference() {
    return providerReference;
  }

  public AttemptStatus status() {
    return status;
  }

  public String failureReason() {
    return failureReason;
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
