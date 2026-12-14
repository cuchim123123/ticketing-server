package ticketing.payment.modules.payment.application.commands.initiateattempt;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.payment.modules.payment.application.exceptions.PaymentAccessDeniedException;
import ticketing.payment.modules.payment.application.exceptions.PaymentProviderUnavailableException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentMetricsPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.AttemptStatus;
import ticketing.payment.modules.payment.domain.valueobjects.InitiationGateStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-05 Two-Step Manual Confirmation Initiation Handler. Enforces object-level ownership, checkout
 * deadlines, and performance payment gates inside Tx1 under row-level locks, deduplicates replays
 * by idempotencyKey, and never holds a DB transaction open across remote provider calls.
 */
public final class InitiateAttemptHandler {
  private final PaymentSessionRepository repository;
  private final PaymentProviderRegistry providerRegistry;
  private final PaymentIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final PaymentMetricsPort metrics;

  public InitiateAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, providerRegistry, idGenerator, transactions, clock, PaymentMetricsPort.noop());
  }

  public InitiateAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      PaymentMetricsPort metrics) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.providerRegistry = Objects.requireNonNull(providerRegistry, "providerRegistry required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.metrics = Objects.requireNonNull(metrics, "metrics required");
  }

  public InitiateAttemptResult handle(InitiateAttemptCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    ProviderCode preferred =
        command.preferredProviderCode() == null || command.preferredProviderCode().isBlank()
            ? null
            : ProviderCode.of(command.preferredProviderCode());
    String idemKey =
        command.idempotencyKey() == null || command.idempotencyKey().isBlank()
            ? "attempt-" + idGenerator.nextId()
            : command.idempotencyKey().trim();

    record RegisteredContext(
        UUID sessionId,
        PaymentAttemptId attemptId,
        PaymentMoney amount,
        PaymentProviderPort provider,
        InitiateAttemptResult replayResult) {}

    // Tx1: Authorize caller, enforce checkout deadline + performance gate, and register attempt
    RegisteredContext ctx =
        transactions.execute(
            () -> {
              PaymentSession session =
                  repository
                      .findByBookingIdForUpdate(command.bookingId())
                      .orElseThrow(
                          () ->
                              new PaymentSessionNotFoundException(
                                  "Payment session not found for booking " + command.bookingId()));
              if (!command.privileged()
                  && (command.requesterId() == null
                      || !session.customerId().equals(command.requesterId()))) {
                throw new PaymentAccessDeniedException(
                    "Customer does not own payment session for booking " + command.bookingId());
              }
              Optional<PaymentAttempt> existingByKey =
                  session.attempts().stream()
                      .filter(a -> a.idempotencyKey().equals(idemKey))
                      .findFirst();
              if (existingByKey.isPresent()) {
                PaymentAttempt existing = existingByKey.get();
                if (existing.providerReference() != null
                    || (existing.status() != AttemptStatus.REGISTERED
                        && existing.status() != AttemptStatus.DISPATCHING)) {
                  return new RegisteredContext(
                      session.id().value(),
                      existing.id(),
                      session.amount(),
                      null,
                      new InitiateAttemptResult(
                          session.id().value(),
                          existing.id().value(),
                          existing.providerCode().value(),
                          existing.providerReference(),
                          existing.status().name(),
                          session.collectionStatus().name(),
                          false,
                          null,
                          null));
                }
                boolean deadlineExpired =
                    session.checkoutDeadline() != null && !now.isBefore(session.checkoutDeadline());
                boolean gateClosed =
                    session.initiationGateStatus() != InitiationGateStatus.OPEN
                        || repository.isPerformanceGateClosed(session.performanceId());
                if (deadlineExpired || gateClosed) {
                  session.closeInitiationGate(now);
                  session.recordProviderOutcome(
                      existing.id(),
                      existing.providerCode(),
                      ProviderOutcomeClassification.DEFINITIVELY_CANCELLED,
                      null,
                      deadlineExpired
                          ? "CHECKOUT_DEADLINE_EXPIRED_ON_REPLAY"
                          : "INITIATION_GATE_CLOSED_ON_REPLAY",
                      false,
                      now);
                  repository.save(session);
                  throw new PaymentDomainException(
                      "Cannot replay payment attempt: initiation gate or checkout deadline closed");
                }
                PaymentProviderPort replayAdapter =
                    providerRegistry
                        .findRegisteredForReconciliation(existing.providerCode())
                        .orElseThrow(
                            () ->
                                new PaymentProviderUnavailableException(
                                    "Registered provider unavailable: "
                                        + existing.providerCode().value()));
                return new RegisteredContext(
                    session.id().value(), existing.id(), session.amount(), replayAdapter, null);
              }
              if (repository.isPerformanceGateClosed(session.performanceId())) {
                session.closeInitiationGate(now);
                repository.save(session);
                throw new PaymentDomainException(
                    "Cannot initiate payment attempt: performance payment gate is CLOSED");
              }
              PaymentProviderPort adapter =
                  providerRegistry
                      .selectEnabledCapableProvider(preferred, session.amount().currency(), false)
                      .orElseThrow(
                          () ->
                              new PaymentProviderUnavailableException(
                                  "No enabled payment provider supports currency "
                                      + session.amount().currency()));
              PaymentAttempt attempt =
                  session.registerAttempt(
                      new PaymentAttemptId(idGenerator.nextId()),
                      adapter.capabilities(),
                      idemKey,
                      now);
              attempt.markDispatching(now);
              repository.save(session);
              metrics.recordAttempt(adapter.capabilities().providerCode().value(), "initiated");
              return new RegisteredContext(
                  session.id().value(), attempt.id(), session.amount(), adapter, null);
            });

    if (ctx.replayResult() != null) {
      return ctx.replayResult();
    }

    // Remote Step 1 (STRICTLY OUTSIDE DB TX): create unconfirmed provider intent (confirm=false)
    // AUD-17: Scope provider Idempotency-Key to sessionId so distinct bookings never collide.
    String providerIdemKey = ctx.sessionId() + ":" + idemKey;
    PaymentProviderPort.ProviderInitiationOutcome initOutcome =
        ctx.provider()
            .initiateCharge(
                new PaymentProviderPort.ProviderInitiationRequest(
                    ctx.sessionId(),
                    ctx.attemptId().value(),
                    command.bookingId(),
                    ctx.amount(),
                    providerIdemKey,
                    command.returnUrl()));

    Instant afterInit = clock.instant();
    record BoundState(
        InitiateAttemptResult result, boolean canConfirmNow, String providerReference) {}

    // Tx2: Durably bind providerReference & inspect gate/deadline before optional Step 2 confirm
    BoundState bound =
        transactions.execute(
            () -> {
              PaymentSession session =
                  repository.findByBookingIdForUpdate(command.bookingId()).orElseThrow();
              boolean releaseAlreadyAuthorized =
                  repository.findReleaseAuthorizationByBookingId(command.bookingId()).isPresent();
              boolean quarantined =
                  session.recordProviderOutcome(
                      ctx.attemptId(),
                      ctx.provider().capabilities().providerCode(),
                      initOutcome.classification(),
                      initOutcome.providerReference(),
                      initOutcome.reason(),
                      releaseAlreadyAuthorized,
                      afterInit);
              PaymentSession saved = repository.save(session, quarantined);
              if (quarantined) {
                repository.recordQuarantine(
                    saved.id().value(),
                    saved.bookingId(),
                    ctx.provider().capabilities().providerCode(),
                    "LATE_OR_DUPLICATE_COLLECTION_AT_INIT");
              }
              PaymentAttempt attempt =
                  saved.attempts().stream()
                      .filter(a -> a.id().equals(ctx.attemptId()))
                      .findFirst()
                      .orElseThrow();
              boolean deadlineActive =
                  saved.checkoutDeadline() == null || afterInit.isBefore(saved.checkoutDeadline());
              boolean confirmEligible =
                  command.confirmImmediately()
                      && deadlineActive
                      && saved.initiationGateStatus() == InitiationGateStatus.OPEN
                      && !repository.isPerformanceGateClosed(saved.performanceId())
                      && initOutcome.classification() == ProviderOutcomeClassification.PENDING
                      && initOutcome.providerReference() != null
                      && !initOutcome.providerReference().isBlank();
              return new BoundState(
                  new InitiateAttemptResult(
                      saved.id().value(),
                      attempt.id().value(),
                      attempt.providerCode().value(),
                      attempt.providerReference(),
                      attempt.status().name(),
                      saved.collectionStatus().name(),
                      quarantined,
                      initOutcome.redirectUrl(),
                      initOutcome.clientSecret()),
                  confirmEligible,
                  attempt.providerReference());
            });

    if (!bound.canConfirmNow()) {
      return bound.result();
    }

    // Remote Step 2 (STRICTLY OUTSIDE DB TX): server-side confirm under bound providerReference
    PaymentProviderPort.ProviderStatusOutcome confirmOutcome =
        ctx.provider()
            .confirmCharge(
                bound.providerReference(), command.paymentMethodId(), providerIdemKey + ":confirm");

    Instant afterConfirm = clock.instant();
    // Tx3: Commit final verified confirmation outcome with single unambiguous outbox event
    return transactions.execute(
        () -> {
          PaymentSession session =
              repository.findByBookingIdForUpdate(command.bookingId()).orElseThrow();
          boolean releaseAlreadyAuthorized =
              repository.findReleaseAuthorizationByBookingId(command.bookingId()).isPresent();
          boolean quarantined =
              session.recordProviderOutcome(
                  ctx.attemptId(),
                  ctx.provider().capabilities().providerCode(),
                  confirmOutcome.classification(),
                  confirmOutcome.providerReference(),
                  confirmOutcome.reason(),
                  releaseAlreadyAuthorized,
                  afterConfirm);
          PaymentSession saved = repository.save(session, quarantined);
          if (quarantined) {
            repository.recordQuarantine(
                saved.id().value(),
                saved.bookingId(),
                ctx.provider().capabilities().providerCode(),
                "LATE_COLLECTION_AFTER_RELEASE_AUTH_ON_CONFIRM");
          }
          PaymentAttempt attempt =
              saved.attempts().stream()
                  .filter(a -> a.id().equals(ctx.attemptId()))
                  .findFirst()
                  .orElseThrow();
          return new InitiateAttemptResult(
              saved.id().value(),
              attempt.id().value(),
              attempt.providerCode().value(),
              attempt.providerReference(),
              attempt.status().name(),
              saved.collectionStatus().name(),
              quarantined,
              initOutcome.redirectUrl(),
              initOutcome.clientSecret());
        });
  }
}
