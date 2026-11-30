package ticketing.payment.modules.payment.application.commands.initiateattempt;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.payment.modules.payment.application.exceptions.PaymentProviderUnavailableException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.valueobjects.InitiationGateStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-05 Two-Step Manual Confirmation Initiation Handler. Never holds a local DB transaction open
 * while calling external payment providers: Tx1 registers attempt -> remote initiateCharge -> Tx2
 * durably binds providerReference -> optional remote confirmCharge under still-OPEN gate -> Tx3
 * commits verified outcome (or quarantines late collection after gate closure).
 */
public final class InitiateAttemptHandler {
  private final PaymentSessionRepository repository;
  private final PaymentProviderRegistry providerRegistry;
  private final PaymentIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public InitiateAttemptHandler(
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
        PaymentProviderPort provider) {}

    // Tx1: Register attempt durably under OPEN gate (enforces INV-013 & ADR-001!)
    RegisteredContext ctx =
        transactions.execute(
            () -> {
              PaymentSession session =
                  repository
                      .findByBookingId(command.bookingId())
                      .orElseThrow(
                          () ->
                              new PaymentSessionNotFoundException(
                                  "Payment session not found for booking " + command.bookingId()));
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
              return new RegisteredContext(
                  session.id().value(), attempt.id(), session.amount(), adapter);
            });

    // Remote Step 1 (STRICTLY OUTSIDE DB TX): create unconfirmed provider intent (confirm=false)
    PaymentProviderPort.ProviderInitiationOutcome initOutcome =
        ctx.provider()
            .initiateCharge(
                new PaymentProviderPort.ProviderInitiationRequest(
                    ctx.sessionId(),
                    ctx.attemptId().value(),
                    command.bookingId(),
                    ctx.amount(),
                    idemKey,
                    command.returnUrl()));

    Instant afterInit = clock.instant();
    record BoundState(
        InitiateAttemptResult result, boolean canConfirmNow, String providerReference) {}

    // Tx2: Durably bind providerReference & inspect whether gate is still OPEN for Step 2 confirm
    BoundState bound =
        transactions.execute(
            () -> {
              PaymentSession session =
                  repository.findByBookingId(command.bookingId()).orElseThrow();
              boolean quarantined =
                  session.recordProviderOutcome(
                      ctx.attemptId(),
                      ctx.provider().capabilities().providerCode(),
                      initOutcome.classification(),
                      initOutcome.providerReference(),
                      initOutcome.reason(),
                      afterInit);
              PaymentSession saved = repository.save(session);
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
              boolean confirmEligible =
                  command.confirmImmediately()
                      && saved.initiationGateStatus() == InitiationGateStatus.OPEN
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
                      initOutcome.redirectUrl()),
                  confirmEligible,
                  attempt.providerReference());
            });

    if (!bound.canConfirmNow()) {
      return bound.result();
    }

    // Remote Step 2 (STRICTLY OUTSIDE DB TX): server-side confirm under bound providerReference
    PaymentProviderPort.ProviderStatusOutcome confirmOutcome =
        ctx.provider().confirmCharge(bound.providerReference(), idemKey + ":confirm");

    Instant afterConfirm = clock.instant();
    // Tx3: Commit final verified confirmation outcome
    return transactions.execute(
        () -> {
          PaymentSession session = repository.findByBookingId(command.bookingId()).orElseThrow();
          boolean quarantined =
              session.recordProviderOutcome(
                  ctx.attemptId(),
                  ctx.provider().capabilities().providerCode(),
                  confirmOutcome.classification(),
                  confirmOutcome.providerReference(),
                  confirmOutcome.reason(),
                  afterConfirm);
          PaymentSession saved = repository.save(session);
          if (quarantined) {
            repository.recordQuarantine(
                saved.id().value(),
                saved.bookingId(),
                ctx.provider().capabilities().providerCode(),
                "LATE_COLLECTION_AFTER_GATE_CLOSED_ON_CONFIRM");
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
              initOutcome.redirectUrl());
        });
  }
}
