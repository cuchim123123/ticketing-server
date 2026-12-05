package ticketing.payment.modules.payment.application.commands.authorizesaferelease;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentClosureTombstone;
import ticketing.payment.modules.payment.domain.valueobjects.ReleaseAuthorization;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * CV-07 / CV-23 Safe Release Authorization Gate. Issues a durable ReleaseAuthorization ONLY when
 * initiation gate is CLOSED (or tombstone exists with no session) AND every recorded payment
 * attempt is proven definitively non-collectible. NEVER authorizes release while any attempt is
 * REGISTERED/DISPATCHING/PENDING/UNKNOWN or when payment is COLLECTED.
 */
public final class AuthorizeSafeReleaseHandler {
  private final PaymentSessionRepository repository;
  private final PaymentIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public AuthorizeSafeReleaseHandler(
      PaymentSessionRepository repository,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public AuthorizeSafeReleaseResult handle(AuthorizeSafeReleaseCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "SAFE_UNPAID_RELEASE"
            : command.reason().trim();
    return transactions.execute(
        () -> {
          Optional<ReleaseAuthorization> existing =
              repository.findReleaseAuthorizationByBookingId(command.bookingId());
          if (existing.isPresent()) {
            ReleaseAuthorization auth = existing.get();
            return new AuthorizeSafeReleaseResult(
                auth.bookingId(), true, auth.id(), null, auth.authorizedAt());
          }
          Optional<PaymentSession> sessionOpt =
              repository.findByBookingIdForUpdate(command.bookingId());
          if (sessionOpt.isEmpty()) {
            Optional<PaymentClosureTombstone> tombstone =
                repository.findClosureTombstone(command.bookingId());
            if (tombstone.isEmpty()) {
              return new AuthorizeSafeReleaseResult(
                  command.bookingId(), false, null, "INITIATION_GATE_NOT_CLOSED", now);
            }
            ReleaseAuthorization created =
                repository.saveReleaseAuthorization(
                    new ReleaseAuthorization(
                        idGenerator.nextId(), command.bookingId(), null, reason, now));
            return new AuthorizeSafeReleaseResult(
                created.bookingId(), true, created.id(), null, created.authorizedAt());
          }
          PaymentSession session = sessionOpt.get();
          if (!session.isSafeForUnpaidRelease()) {
            return new AuthorizeSafeReleaseResult(
                command.bookingId(),
                false,
                null,
                "UNRESOLVED_OR_COLLECTED_PAYMENT_BLOCKS_RELEASE",
                now);
          }
          ReleaseAuthorization created =
              repository.saveReleaseAuthorization(
                  new ReleaseAuthorization(
                      idGenerator.nextId(),
                      command.bookingId(),
                      session.id().value(),
                      reason,
                      now));
          return new AuthorizeSafeReleaseResult(
              created.bookingId(), true, created.id(), null, created.authorizedAt());
        });
  }
}
