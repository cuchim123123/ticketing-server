package ticketing.booking.modules.booking.application.commands.handlerefundsettled;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.models.BookingEventPayloadFactory;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class HandleRefundSettledHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final BookingMetricsPort metrics;

  public HandleRefundSettledHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, messaging, idGenerator, transactions, clock, BookingMetricsPort.noop());
  }

  public HandleRefundSettledHandler(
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

  public HandleRefundSettledResult handle(HandleRefundSettledCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    return transactions.execute(
        () -> {
          Booking booking =
              repository
                  .findByIdForUpdate(command.bookingId())
                  .orElseThrow(
                      () ->
                          new BookingNotFoundException(
                              "Booking not found: " + command.bookingId()));
          boolean first =
              messaging.recordInboxOnce(
                  msgId, "payment-integration-service", opId, "RefundSettled", now);
          if (!first) {
            return new HandleRefundSettledResult(
                booking.id(),
                booking.bookingStatus().name(),
                booking.paymentStatus().name(),
                true,
                booking.updatedAt());
          }
          booking.markRefundSettled(now);
          Booking saved = repository.save(booking);
          metrics.recordBookingTransition(saved.bookingStatus().name());
          messaging.appendTimeline(
              idGenerator.nextId(),
              saved.id(),
              "REFUND_SETTLED",
              "Full refund settled: " + command.providerRefundReference(),
              now);
          messaging.enqueueOutbox(
              idGenerator.nextId(),
              "Booking",
              saved.id(),
              saved.version(),
              "BookingRefunded",
              "KAFKA",
              "ticketing.booking.events.v1",
              saved.id().toString(),
              idGenerator.nextId(),
              opId,
              BookingEventPayloadFactory.buildCanonicalBookingEvent(
                  saved,
                  now,
                  false,
                  null,
                  null,
                  command.providerRefundReference() == null
                      ? ""
                      : command.providerRefundReference(),
                  null),
              now);
          return new HandleRefundSettledResult(
              saved.id(),
              saved.bookingStatus().name(),
              saved.paymentStatus().name(),
              false,
              saved.updatedAt());
        });
  }
}
