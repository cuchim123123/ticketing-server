package ticketing.booking.modules.booking.application.commands.startcheckout;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.booking.modules.booking.application.exceptions.BookingAccessDeniedException;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class StartCheckoutHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final BookingMetricsPort metrics;

  public StartCheckoutHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, messaging, idGenerator, transactions, clock, BookingMetricsPort.noop());
  }

  public StartCheckoutHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.messaging = Objects.requireNonNull(messaging, "messaging required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.metrics = Objects.requireNonNull(metrics, "metrics required");
  }

  public StartCheckoutResult handle(StartCheckoutCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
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
          booking.openCheckout(command.paymentSessionId(), now);
          Booking saved = repository.save(booking);
          metrics.recordBookingTransition(saved.bookingStatus().name());
          messaging.appendTimeline(
              idGenerator.nextId(),
              saved.id(),
              "CHECKOUT_OPENED",
              "Checkout opened with payment session " + saved.paymentSessionId(),
              now);
          return new StartCheckoutResult(
              saved.id(),
              saved.bookingStatus().name(),
              saved.paymentStatus().name(),
              saved.paymentSessionId(),
              saved.checkoutDeadline(),
              saved.totalAmountMinor(),
              saved.currency());
        });
  }
}
