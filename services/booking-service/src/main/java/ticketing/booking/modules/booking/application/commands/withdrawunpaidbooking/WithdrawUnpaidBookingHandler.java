package ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.exceptions.BookingAccessDeniedException;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.exceptions.BookingDomainException;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class WithdrawUnpaidBookingHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public WithdrawUnpaidBookingHandler(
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

  public WithdrawUnpaidBookingResult handle(WithdrawUnpaidBookingCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "CUSTOMER_WITHDREW_UNPAID"
            : command.reason().trim().replace("\"", "");
    return transactions.execute(
        () -> {
          Booking booking =
              repository
                  .findByIdForUpdate(command.bookingId())
                  .orElseThrow(
                      () ->
                          new BookingNotFoundException(
                              "Booking not found: " + command.bookingId()));
          if (!booking.customerId().equals(command.customerId())) {
            throw new BookingAccessDeniedException("Booking belongs to another customer");
          }
          if (booking.bookingStatus() != BookingStatus.PREPARING
              && booking.bookingStatus() != BookingStatus.CHECKOUT_OPEN) {
            throw new BookingDomainException(
                "WITHDRAW_NOT_ALLOWED",
                "Unpaid withdrawal only allowed in PREPARING or CHECKOUT_OPEN; was "
                    + booking.bookingStatus());
          }
          CancellationIntent existing =
              repository.findCancellationIntent(booking.id()).orElse(null);
          CancellationIntent intent;
          if (existing == null) {
            intent =
                repository.saveCancellationIntent(
                    new CancellationIntent(
                        idGenerator.nextId(),
                        booking.id(),
                        CancellationIntentType.UNPAID_WITHDRAWAL,
                        now,
                        reason,
                        false));
            UUID opId = idGenerator.nextId();
            messaging.appendTimeline(
                idGenerator.nextId(),
                booking.id(),
                "UNPAID_WITHDRAWAL_REQUESTED",
                "Closing payment initiation gate; waiting for safe ReleaseAuthorization (CV-07/25)",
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
                    + "\",\"reason\":\""
                    + reason
                    + "\"}",
                now);
          } else {
            intent = existing;
          }
          return new WithdrawUnpaidBookingResult(
              booking.id(),
              booking.bookingStatus().name(),
              intent.intentType().name(),
              intent.requestedAt(),
              true);
        });
  }
}
