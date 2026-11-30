package ticketing.booking.modules.booking.application.commands.handleorganizercancellation;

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
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class HandleOrganizerCancellationHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public HandleOrganizerCancellationHandler(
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

  public HandleOrganizerCancellationResult handle(HandleOrganizerCancellationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "ORGANIZER_CANCELLED_PERFORMANCE"
            : command.reason().trim().replace("\"", "");
    return transactions.execute(
        () -> {
          boolean first =
              messaging.recordInboxOnce(
                  msgId, "event-catalog-service", opId, "StartOrganizerCancellationRefunds", now);
          if (!first) {
            return new HandleOrganizerCancellationResult(command.performanceId(), 0, 0, 0, true);
          }
          List<Booking> bookings = repository.findByPerformanceId(command.performanceId());
          int refunds = 0;
          int unpaidClosures = 0;
          for (Booking booking : bookings) {
            if (booking.bookingStatus() == BookingStatus.UNPAID_CLOSED
                || booking.bookingStatus() == BookingStatus.REFUNDED) {
              continue;
            }
            booking.initiateOrganizerCancellation(now);
            Booking saved = repository.save(booking);
            if (repository.findCancellationIntent(saved.id()).isEmpty()) {
              repository.saveCancellationIntent(
                  new CancellationIntent(
                      idGenerator.nextId(),
                      saved.id(),
                      CancellationIntentType.ORGANIZER_CANCELLATION,
                      now,
                      reason,
                      false));
            }
            if (saved.paymentStatus() == PaymentStatus.COLLECTED) {
              refunds++;
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "BlockBookingEntitlement",
                  "SQS",
                  "ticketing.commands.fifo",
                  "performance:" + saved.performanceId(),
                  opId,
                  opId,
                  "{\"bookingId\":\""
                      + saved.id()
                      + "\",\"performanceId\":\""
                      + saved.performanceId()
                      + "\",\"customerId\":\""
                      + saved.customerId()
                      + "\",\"cancellationType\":\"ORGANIZER\"}",
                  now);
            } else {
              unpaidClosures++;
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "ClosePaymentInitiation",
                  "SQS",
                  "payment.commands.fifo",
                  "booking:" + saved.id(),
                  opId,
                  opId,
                  "{\"bookingId\":\""
                      + saved.id()
                      + "\",\"reservationId\":\""
                      + saved.reservationId()
                      + "\",\"reason\":\""
                      + reason
                      + "\"}",
                  now);
            }
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "ORGANIZER_CANCELLATION_APPLIED",
                "Organizer cancelled performance " + command.performanceId() + " (" + reason + ")",
                now);
          }
          return new HandleOrganizerCancellationResult(
              command.performanceId(), bookings.size(), refunds, unpaidClosures, false);
        });
  }
}
