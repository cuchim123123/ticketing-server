package ticketing.booking.modules.booking.application.commands.requestpaidcancellation;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.exceptions.BookingAccessDeniedException;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.models.BookingEventPayloadFactory;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class RequestPaidCancellationHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final BookingMetricsPort metrics;

  public RequestPaidCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, messaging, idGenerator, transactions, clock, BookingMetricsPort.noop());
  }

  public RequestPaidCancellationHandler(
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

  public RequestPaidCancellationResult handle(RequestPaidCancellationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "CUSTOMER_CANCELLED"
            : BookingEventPayloadFactory.escapeJson(command.reason().trim());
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
          boolean firstRequest = booking.bookingStatus() == BookingStatus.CONFIRMED;
          booking.requestPaidCancellation(now);
          Booking saved = repository.save(booking);
          if (firstRequest) {
            metrics.recordBookingTransition(saved.bookingStatus().name());
            if (repository.findCancellationIntent(saved.id()).isEmpty()) {
              repository.saveCancellationIntent(
                  new CancellationIntent(
                      idGenerator.nextId(),
                      saved.id(),
                      CancellationIntentType.PAID_CUSTOMER_CANCELLATION,
                      now,
                      reason,
                      false));
            }
            UUID corrId = idGenerator.nextId();
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "PAID_CANCELLATION_REQUESTED",
                "Requesting irreversible entitlement block from Ticketing before refund (CV-10)",
                now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BlockBookingEntitlement",
                "SQS",
                "ticketing.commands.fifo",
                "booking:" + saved.id(),
                idGenerator.nextId(),
                corrId,
                "{\"bookingId\":\""
                    + saved.id()
                    + "\",\"performanceId\":\""
                    + saved.performanceId()
                    + "\",\"customerId\":\""
                    + saved.customerId()
                    + "\",\"cancellationType\":\"ORDINARY\",\"reason\":\""
                    + reason
                    + "\"}",
                now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BookingCancellationPending",
                "KAFKA",
                "ticketing.booking.events.v1",
                saved.id().toString(),
                idGenerator.nextId(),
                corrId,
                BookingEventPayloadFactory.buildCanonicalBookingEvent(
                    saved, now, false, null, null, null, reason),
                now);
          }
          return new RequestPaidCancellationResult(
              saved.id(), saved.bookingStatus().name(), saved.updatedAt());
        });
  }
}
