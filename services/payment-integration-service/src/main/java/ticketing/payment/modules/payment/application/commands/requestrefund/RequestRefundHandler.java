package ticketing.payment.modules.payment.application.commands.requestrefund;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.payment.modules.payment.application.exceptions.PaymentProviderUnavailableException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.entities.RefundOperation;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.RefundOperationId;
import ticketing.payment.modules.payment.domain.valueobjects.RefundStatus;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * CV-24 Refund Authority Handler. Strictly binds every refund to the original collected provider
 * and collected attempt reference under a row-level session lock, enforces cumulative refunded <=
 * collected amount, deduplicates by idempotencyKey, executes remote provider refund strictly
 * outside DB transactions, and supports reconciliation of REQUESTED/PENDING refunds.
 */
public final class RequestRefundHandler {
  private final PaymentSessionRepository repository;
  private final PaymentProviderRegistry providerRegistry;
  private final PaymentIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RequestRefundHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.providerRegistry = Objects.requireNonNull(providerRegistry, "providerRegistry required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public RequestRefundResult handle(RequestRefundCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String idemKey =
        command.idempotencyKey() == null || command.idempotencyKey().isBlank()
            ? "refund-" + command.bookingId()
            : command.idempotencyKey().trim();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "CANCELLATION_FULL_REFUND"
            : command.reason().trim();

    record PreparedRefund(
        UUID sessionId,
        RefundOperation refund,
        String collectedProviderRef,
        PaymentProviderPort adapter,
        boolean replay) {}

    PreparedRefund prep =
        transactions.execute(
            () -> {
              PaymentSession session =
                  repository
                      .findByBookingIdForUpdate(command.bookingId())
                      .orElseThrow(
                          () ->
                              new PaymentSessionNotFoundException(
                                  "Payment session not found for booking " + command.bookingId()));
              Optional<RefundOperation> existing =
                  repository.findRefundByIdempotencyKeyForUpdate(idemKey);
              if (existing.isPresent()) {
                RefundOperation prior = existing.get();
                boolean needsRedrive =
                    (prior.status() == RefundStatus.REQUESTED
                            || prior.status() == RefundStatus.PENDING)
                        && (prior.providerRefundReference() == null
                            || prior.providerRefundReference().isBlank());
                if (!needsRedrive) {
                  return new PreparedRefund(session.id().value(), prior, null, null, true);
                }
                PaymentProviderPort replayAdapter =
                    providerRegistry
                        .findRegisteredForReconciliation(prior.providerCode())
                        .orElseThrow(
                            () ->
                                new PaymentProviderUnavailableException(
                                    "Collected provider adapter unavailable for refund: "
                                        + prior.providerCode().value()));
                String collectedRef =
                    session.attempts().stream()
                        .filter(a -> a.status() == AttemptStatus.CONFIRMED_COLLECTED)
                        .map(PaymentAttempt::providerReference)
                        .filter(ref -> ref != null && !ref.isBlank())
                        .findFirst()
                        .orElseThrow(
                            () ->
                                new PaymentDomainException(
                                    "Collected payment attempt is missing authoritative"
                                        + " providerReference"));
                return new PreparedRefund(
                    session.id().value(), prior, collectedRef, replayAdapter, false);
              }
              ProviderCode collectedProvider = session.collectedProviderCode();
              if (collectedProvider == null) {
                throw new PaymentDomainException(
                    "Cannot refund session without collected provider");
              }
              PaymentProviderPort adapter =
                  providerRegistry
                      .findRegisteredForReconciliation(collectedProvider)
                      .orElseThrow(
                          () ->
                              new PaymentProviderUnavailableException(
                                  "Collected provider adapter unavailable for refund: "
                                      + collectedProvider.value()));
              List<RefundOperation> priorRefunds =
                  repository.findRefundsBySessionId(session.id().value());
              long alreadyRefunded =
                  priorRefunds.stream()
                      .filter(r -> r.status() != RefundStatus.FAILED)
                      .mapToLong(r -> r.amount().amountMinorUnits())
                      .sum();
              if (alreadyRefunded + command.amountMinorUnits()
                  > session.amount().amountMinorUnits()) {
                throw new PaymentDomainException(
                    "CV-24: Cumulative refund amount would exceed collected amount");
              }
              String collectedRef =
                  session.attempts().stream()
                      .filter(a -> a.status() == AttemptStatus.CONFIRMED_COLLECTED)
                      .map(PaymentAttempt::providerReference)
                      .filter(ref -> ref != null && !ref.isBlank())
                      .findFirst()
                      .orElseThrow(
                          () ->
                              new PaymentDomainException(
                                  "Collected payment attempt is missing authoritative"
                                      + " providerReference"));
              RefundOperation created =
                  session.requestRefund(
                      new RefundOperationId(idGenerator.nextId()),
                      new PaymentMoney(command.amountMinorUnits(), command.currency()),
                      adapter.capabilities(),
                      reason,
                      idemKey,
                      now);
              RefundOperation saved =
                  repository.saveRefund(session.id().value(), session.bookingId(), created);
              return new PreparedRefund(session.id().value(), saved, collectedRef, adapter, false);
            });

    if (prep.replay()) {
      RefundOperation r = prep.refund();
      return new RequestRefundResult(
          r.id().value(),
          command.bookingId(),
          r.providerCode().value(),
          r.amount().amountMinorUnits(),
          r.amount().currency(),
          r.status().name(),
          r.providerRefundReference(),
          true,
          r.updatedAt());
    }

    // Remote provider refund strictly OUTSIDE DB transaction!
    PaymentProviderPort.ProviderRefundOutcome outcome =
        prep.adapter()
            .refundCharge(
                new PaymentProviderPort.ProviderRefundRequest(
                    prep.refund().id().value(),
                    prep.collectedProviderRef(),
                    prep.refund().amount(),
                    prep.refund().idempotencyKey(),
                    prep.refund().reason()));

    Instant afterCall = clock.instant();
    return transactions.execute(
        () -> {
          RefundOperation loaded =
              repository.findRefundByIdempotencyKeyForUpdate(idemKey).orElseThrow();
          loaded.recordProviderResult(
              outcome.confirmed(), outcome.pending(), outcome.providerRefundReference(), afterCall);
          RefundOperation saved =
              repository.saveRefund(prep.sessionId(), command.bookingId(), loaded);
          return new RequestRefundResult(
              saved.id().value(),
              command.bookingId(),
              saved.providerCode().value(),
              saved.amount().amountMinorUnits(),
              saved.amount().currency(),
              saved.status().name(),
              saved.providerRefundReference(),
              false,
              saved.updatedAt());
        });
  }

  /**
   * Reconciles a non-terminal (REQUESTED or PENDING) refund outside DB transactions, re-submitting
   * with the identical provider Idempotency-Key if no provider refund reference was recorded yet,
   * or querying refund status once a reference is known.
   */
  public Optional<RequestRefundResult> reconcilePendingRefund(UUID bookingId, UUID refundId) {
    Objects.requireNonNull(bookingId, "bookingId required");
    Objects.requireNonNull(refundId, "refundId required");
    record PendingContext(
        UUID sessionId,
        RefundOperation refund,
        String collectedProviderRef,
        PaymentProviderPort adapter) {}

    Optional<PendingContext> ctxOpt =
        transactions.execute(
            () -> {
              Optional<RefundOperation> refundOpt = repository.findRefundById(refundId);
              if (refundOpt.isEmpty()) {
                return Optional.empty();
              }
              RefundOperation refund = refundOpt.get();
              if (refund.status() == RefundStatus.CONFIRMED
                  || refund.status() == RefundStatus.FAILED) {
                return Optional.empty();
              }
              Optional<PaymentSession> sessionOpt = repository.findByBookingId(bookingId);
              if (sessionOpt.isEmpty()) {
                return Optional.empty();
              }
              PaymentSession session = sessionOpt.get();
              Optional<PaymentProviderPort> adapterOpt =
                  providerRegistry.findRegisteredForReconciliation(refund.providerCode());
              if (adapterOpt.isEmpty()) {
                return Optional.empty();
              }
              String collectedRef =
                  session.attempts().stream()
                      .filter(a -> a.status() == AttemptStatus.CONFIRMED_COLLECTED)
                      .map(PaymentAttempt::providerReference)
                      .filter(ref -> ref != null && !ref.isBlank())
                      .findFirst()
                      .orElse(null);
              return Optional.of(
                  new PendingContext(session.id().value(), refund, collectedRef, adapterOpt.get()));
            });
    if (ctxOpt.isEmpty()) {
      return Optional.empty();
    }
    PendingContext ctx = ctxOpt.get();
    PaymentProviderPort.ProviderRefundOutcome outcome;
    if (ctx.refund().providerRefundReference() != null
        && !ctx.refund().providerRefundReference().isBlank()) {
      outcome =
          ctx.adapter()
              .queryRefundStatus(
                  ctx.refund().providerRefundReference(), ctx.refund().idempotencyKey());
    } else if (ctx.collectedProviderRef() != null) {
      outcome =
          ctx.adapter()
              .refundCharge(
                  new PaymentProviderPort.ProviderRefundRequest(
                      ctx.refund().id().value(),
                      ctx.collectedProviderRef(),
                      ctx.refund().amount(),
                      ctx.refund().idempotencyKey(),
                      ctx.refund().reason()));
    } else {
      return Optional.empty();
    }
    Instant afterCall = clock.instant();
    return transactions.execute(
        () -> {
          Optional<RefundOperation> latestOpt = repository.findRefundByIdForUpdate(refundId);
          if (latestOpt.isEmpty()) {
            return Optional.empty();
          }
          RefundOperation latest = latestOpt.get();
          if (latest.status() == RefundStatus.CONFIRMED || latest.status() == RefundStatus.FAILED) {
            return Optional.empty();
          }
          latest.recordProviderResult(
              outcome.confirmed(), outcome.pending(), outcome.providerRefundReference(), afterCall);
          RefundOperation saved = repository.saveRefund(ctx.sessionId(), bookingId, latest);
          return Optional.of(
              new RequestRefundResult(
                  saved.id().value(),
                  bookingId,
                  saved.providerCode().value(),
                  saved.amount().amountMinorUnits(),
                  saved.amount().currency(),
                  saved.status().name(),
                  saved.providerRefundReference(),
                  false,
                  saved.updatedAt()));
        });
  }
}
