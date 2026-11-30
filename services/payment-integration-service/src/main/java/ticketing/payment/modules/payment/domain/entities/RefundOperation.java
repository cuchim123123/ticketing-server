package ticketing.payment.modules.payment.domain.entities;

import java.time.Instant;
import java.util.Objects;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.RefundOperationId;
import ticketing.payment.modules.payment.domain.valueobjects.RefundStatus;

public final class RefundOperation {
  private final RefundOperationId id;
  private final ProviderCode providerCode;
  private final PaymentMoney amount;
  private final String reason;
  private RefundStatus status;
  private String providerRefundReference;
  private final String idempotencyKey;
  private final Instant createdAt;
  private Instant updatedAt;

  private RefundOperation(
      RefundOperationId id,
      ProviderCode providerCode,
      PaymentMoney amount,
      String reason,
      RefundStatus status,
      String providerRefundReference,
      String idempotencyKey,
      Instant createdAt,
      Instant updatedAt) {
    this.id = Objects.requireNonNull(id, "id required");
    this.providerCode = Objects.requireNonNull(providerCode, "providerCode required");
    this.amount = Objects.requireNonNull(amount, "amount required");
    if (reason == null || reason.isBlank()) {
      throw new PaymentDomainException("Refund reason is required");
    }
    this.reason = reason;
    this.status = Objects.requireNonNull(status, "status required");
    this.providerRefundReference = providerRefundReference;
    if (idempotencyKey == null || idempotencyKey.isBlank()) {
      throw new PaymentDomainException("Refund idempotencyKey is required");
    }
    this.idempotencyKey = idempotencyKey;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public static RefundOperation reconstitute(
      RefundOperationId id,
      ProviderCode providerCode,
      PaymentMoney amount,
      String reason,
      RefundStatus status,
      String providerRefundReference,
      String idempotencyKey,
      Instant createdAt,
      Instant updatedAt) {
    return new RefundOperation(
        id,
        providerCode,
        amount,
        reason,
        status,
        providerRefundReference,
        idempotencyKey,
        createdAt,
        updatedAt);
  }

  public static RefundOperation request(
      RefundOperationId id,
      ProviderCode collectedProviderCode,
      PaymentMoney collectedAmount,
      PaymentMoney refundAmount,
      PaymentProviderCapabilities providerCapabilities,
      String reason,
      String idempotencyKey,
      Instant now) {
    Objects.requireNonNull(collectedProviderCode, "collectedProviderCode required");
    Objects.requireNonNull(providerCapabilities, "providerCapabilities required");
    if (!providerCapabilities.providerCode().equals(collectedProviderCode)) {
      throw new PaymentDomainException(
          "ADR-001: Refund MUST route to collected provider "
              + collectedProviderCode.value()
              + ", not "
              + providerCapabilities.providerCode().value());
    }
    if (!collectedAmount.currency().equals(refundAmount.currency())) {
      throw new PaymentDomainException("Refund currency must match collected payment currency");
    }
    if (refundAmount.amountMinorUnits() > collectedAmount.amountMinorUnits()) {
      throw new PaymentDomainException("Refund amount cannot exceed collected amount");
    }
    boolean isPartial = refundAmount.amountMinorUnits() < collectedAmount.amountMinorUnits();
    if (isPartial && !providerCapabilities.supportsPartialRefund()) {
      throw new PaymentDomainException(
          "Provider " + collectedProviderCode.value() + " does not support partial refunds");
    }
    return new RefundOperation(
        id,
        collectedProviderCode,
        refundAmount,
        reason,
        RefundStatus.REQUESTED,
        null,
        idempotencyKey,
        now,
        now);
  }

  public void recordProviderResult(
      boolean confirmed, boolean pending, String providerRef, Instant now) {
    if (providerRef != null && !providerRef.isBlank()) {
      this.providerRefundReference = providerRef;
    }
    if (confirmed) {
      this.status = RefundStatus.CONFIRMED;
    } else if (pending) {
      this.status = RefundStatus.PENDING;
    } else {
      this.status = RefundStatus.FAILED;
    }
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public String providerRefundReference() {
    return providerRefundReference;
  }

  public RefundOperationId id() {
    return id;
  }

  public ProviderCode providerCode() {
    return providerCode;
  }

  public PaymentMoney amount() {
    return amount;
  }

  public String reason() {
    return reason;
  }

  public RefundStatus status() {
    return status;
  }

  public String idempotencyKey() {
    return idempotencyKey;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
