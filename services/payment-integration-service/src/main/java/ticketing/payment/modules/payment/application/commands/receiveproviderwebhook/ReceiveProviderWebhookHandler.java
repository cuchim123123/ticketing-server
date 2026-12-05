package ticketing.payment.modules.payment.application.commands.receiveproviderwebhook;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.payment.modules.payment.application.exceptions.PaymentProviderUnavailableException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

public final class ReceiveProviderWebhookHandler {
  private final PaymentProviderRegistry providerRegistry;
  private final PaymentSessionRepository sessionRepository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ReceiveProviderWebhookHandler(
      PaymentProviderRegistry providerRegistry,
      PaymentSessionRepository sessionRepository,
      TransactionRunner transactions,
      Clock clock) {
    this.providerRegistry = Objects.requireNonNull(providerRegistry, "providerRegistry required");
    this.sessionRepository =
        Objects.requireNonNull(sessionRepository, "sessionRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ReceiveProviderWebhookResult handle(ReceiveProviderWebhookCommand cmd) {
    Objects.requireNonNull(cmd, "command required");
    ProviderCode providerCode = ProviderCode.of(cmd.providerCode());
    PaymentProviderPort adapter =
        providerRegistry
            .findRegisteredForReconciliation(providerCode)
            .orElseThrow(
                () ->
                    new PaymentProviderUnavailableException(
                        "Payment provider adapter is not configured: " + providerCode.value()));
    Instant now = clock.instant();
    // Signature verification runs strictly outside the database transaction on raw UTF-8 bytes.
    PaymentProviderPort.VerifiedWebhookEvent verified =
        adapter.verifyAndParseWebhook(cmd.rawBody(), cmd.headers(), now);
    return transactions.execute(
        () -> {
          boolean inserted =
              sessionRepository.recordWebhookInboxIfAbsent(
                  providerCode, verified.providerEventId(), true, cmd.rawBody());
          if (!inserted) {
            return new ReceiveProviderWebhookResult(
                providerCode.value(), verified.providerEventId(), true, false);
          }
          if (verified.ignored() || verified.attemptId() == null) {
            return new ReceiveProviderWebhookResult(
                providerCode.value(), verified.providerEventId(), false, false);
          }
          PaymentSession session =
              sessionRepository
                  .findByAttemptIdForUpdate(new PaymentAttemptId(verified.attemptId()))
                  .orElseThrow(
                      () ->
                          new PaymentSessionNotFoundException(
                              "Payment session not found for attempt: " + verified.attemptId()));
          boolean releaseAlreadyAuthorized =
              sessionRepository
                  .findReleaseAuthorizationByBookingId(session.bookingId())
                  .isPresent();
          boolean quarantined =
              session.recordProviderOutcome(
                  new PaymentAttemptId(verified.attemptId()),
                  providerCode,
                  verified.classification(),
                  verified.providerReference(),
                  verified.reason(),
                  releaseAlreadyAuthorized,
                  now);
          sessionRepository.save(session, quarantined);
          if (quarantined) {
            sessionRepository.recordQuarantine(
                session.id().value(),
                session.bookingId(),
                providerCode,
                "LATE_OR_DUPLICATE_COLLECTION_AFTER_RELEASE_AUTH");
          }
          return new ReceiveProviderWebhookResult(
              providerCode.value(), verified.providerEventId(), false, quarantined);
        });
  }
}
