package ticketing.booking.modules.booking.application.commands.handlerefundsettled;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class HandleRefundSettledHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public HandleRefundSettledHandler(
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
              "booking.events",
              saved.id().toString(),
              opId,
              opId,
              "{\"bookingId\":\""
                  + saved.id()
                  + "\",\"status\":\"REFUNDED\",\"providerRefundReference\":\""
                  + (command.providerRefundReference() == null
                      ? ""
                      : command.providerRefundReference().replace("\"", ""))
                  + "\"}",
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
