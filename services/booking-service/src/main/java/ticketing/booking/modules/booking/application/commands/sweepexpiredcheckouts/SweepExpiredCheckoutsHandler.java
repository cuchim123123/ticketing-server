package ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

/**
 * Automatic checkout-deadline expiry sweeper (ISS-012 / CV-07 / CV-23). Closes payment initiation
 * on expired unpaid bookings so Payment authority can prove non-collectibility and issue a durable
 * ReleaseAuthorization before inventory is released.
 */
public final class SweepExpiredCheckoutsHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public SweepExpiredCheckoutsHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.messaging = Objects.requireNonNull(messaging, "messaging required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public SweepExpiredCheckoutsResult handle(SweepExpiredCheckoutsCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    int swept =
        transactions.execute(
            () -> {
              List<Booking> expired =
                  repository.findExpiredUnpaidBookings(now, command.batchLimit());
              int count = 0;
              for (Booking candidate : expired) {
                Booking booking = repository.findByIdForUpdate(candidate.id()).orElse(candidate);
                if (booking.bookingStatus() != BookingStatus.PREPARING
                    && booking.bookingStatus() != BookingStatus.CHECKOUT_OPEN) {
                  continue;
                }
                if (now.isBefore(booking.checkoutDeadline())) {
                  continue;
                }
                if (repository.findCancellationIntent(booking.id()).isPresent()) {
                  continue;
                }
                repository.saveCancellationIntent(
                    new CancellationIntent(
                        idGenerator.nextId(),
                        booking.id(),
                        CancellationIntentType.UNPAID_WITHDRAWAL,
                        now,
                        "CHECKOUT_DEADLINE_EXPIRED",
                        false));
                UUID opId = idGenerator.nextId();
                messaging.appendTimeline(
                    idGenerator.nextId(),
                    booking.id(),
                    "CHECKOUT_DEADLINE_EXPIRED",
                    "Checkout deadline passed; requesting payment initiation closure and safe ReleaseAuthorization",
                    now);
                messaging.enqueueOutbox(
                    idGenerator.nextId(),
                    "Booking",
                    booking.id(),
                    booking.version(),
                    "ClosePaymentInitiation",
                    "SQS",
                    "payment.commands.fifo",
                    "booking:" + booking.id(),
                    opId,
                    opId,
                    "{\"bookingId\":\""
                        + booking.id()
                        + "\",\"reservationId\":\""
                        + booking.reservationId()
                        + "\",\"reason\":\"CHECKOUT_DEADLINE_EXPIRED\"}",
                    now);
                count++;
              }
              return count;
            });
    return new SweepExpiredCheckoutsResult(swept);
  }
}
