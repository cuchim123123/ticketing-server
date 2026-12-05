package ticketing.payment.modules.payment.application.commands.reconcileattempt;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.payment.modules.payment.application.exceptions.PaymentProviderUnavailableException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * Authoritative reconciliation handler (CV-08, CV-18, CV-19). Always routes inquiry/cancellation to
 * the attempt's original registered provider outside the DB transaction; NEVER treats NOT_FOUND or
 * timeout as definitively non-collectible.
 */
public final class ReconcileAttemptHandler {
  private final PaymentSessionRepository repository;
  private final PaymentProviderRegistry providerRegistry;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ReconcileAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.providerRegistry = Objects.requireNonNull(providerRegistry, "providerRegistry required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ReconcileAttemptResult handle(ReconcileAttemptCommand command) {
    Objects.requireNonNull(command, "command required");
    record TargetAttempt(
        PaymentAttemptId attemptId,
        ProviderCode providerCode,
        String providerReference,
        String idempotencyKey) {}

    TargetAttempt target =
        transactions.execute(
            () -> {
              PaymentSession session =
                  repository
                      .findByBookingId(command.bookingId())
                      .orElseThrow(
                          () ->
                              new PaymentSessionNotFoundException(
                                  "Payment session not found for booking " + command.bookingId()));
              PaymentAttempt attempt =
                  command.attemptId() != null
                      ? session.attempts().stream()
                          .filter(a -> a.id().value().equals(command.attemptId()))
                          .findFirst()
                          .orElseThrow(
                              () ->
                                  new PaymentDomainException(
                                      "Attempt not found: " + command.attemptId()))
                      : session.attempts().stream()
                          .filter(PaymentAttempt::isUnresolved)
                          .findFirst()
                          .orElseThrow(
                              () ->
                                  new PaymentDomainException("No unresolved attempt to reconcile"));
              return new TargetAttempt(
                  attempt.id(),
                  attempt.providerCode(),
                  attempt.providerReference(),
                  attempt.idempotencyKey());
            });

    // Strictly query/cancel via the attempt's ORIGINAL provider (even if disabled for new
    // attempts!)
    PaymentProviderPort adapter =
        providerRegistry
            .findRegisteredForReconciliation(target.providerCode())
            .orElseThrow(
                () ->
                    new PaymentProviderUnavailableException(
                        "No provider adapter registered for reconciliation of "
                            + target.providerCode().value()));

    // Remote provider call strictly OUTSIDE DB transaction!
    ProviderOutcomeClassification classification;
    String observedRef;
    String reason;
    if (command.attemptCancel() && adapter.capabilities().supportsExplicitCancel()) {
      PaymentProviderPort.ProviderCancelOutcome cancelOut =
          adapter.cancelCharge(target.providerReference(), target.idempotencyKey() + ":cancel");
      classification = cancelOut.classification();
      observedRef = cancelOut.providerReference();
      reason = cancelOut.reason();
    } else {
      PaymentProviderPort.ProviderStatusOutcome statusOut =
          adapter.queryStatus(target.providerReference(), target.idempotencyKey());
      classification = statusOut.classification();
      observedRef = statusOut.providerReference();
      reason = statusOut.reason();
    }

    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          PaymentSession session =
              repository.findByBookingIdForUpdate(command.bookingId()).orElseThrow();
          boolean releaseAlreadyAuthorized =
              repository.findReleaseAuthorizationByBookingId(command.bookingId()).isPresent();
          boolean quarantined =
              session.recordProviderOutcome(
                  target.attemptId(),
                  target.providerCode(),
                  classification,
                  observedRef,
                  reason,
                  releaseAlreadyAuthorized,
                  now);
          PaymentSession saved = repository.save(session, quarantined);
          if (quarantined) {
            repository.recordQuarantine(
                saved.id().value(),
                saved.bookingId(),
                target.providerCode(),
                "LATE_OR_DUPLICATE_COLLECTION_RECONCILED");
          }
          PaymentAttempt updated =
              saved.attempts().stream()
                  .filter(a -> a.id().equals(target.attemptId()))
                  .findFirst()
                  .orElseThrow();
          return new ReconcileAttemptResult(
              saved.id().value(),
              updated.id().value(),
              updated.providerCode().value(),
              updated.status().name(),
              saved.collectionStatus().name(),
              saved.isSafeForUnpaidRelease(),
              quarantined);
        });
  }
}
