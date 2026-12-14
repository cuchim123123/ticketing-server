package ticketing.booking.modules.booking.application.commands.materializebooking;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingEventPayloadFactory;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class MaterializeBookingHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final BookingMetricsPort metrics;

  public MaterializeBookingHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, messaging, idGenerator, transactions, clock, BookingMetricsPort.noop());
  }

  public MaterializeBookingHandler(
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

  public MaterializeBookingResult handle(MaterializeBookingCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    return transactions.execute(
        () -> {
          boolean first =
              messaging.recordInboxOnce(
                  msgId, "inventory-reservation-service", opId, "ReservationHeld", now);
          Optional<Booking> existing = repository.findByReservationId(command.reservationId());
          if (!first || existing.isPresent()) {
            Booking found = existing.orElseThrow();
            return new MaterializeBookingResult(
                found.id(),
                found.reservationId(),
                found.bookingStatus().name(),
                found.paymentStatus().name(),
                found.totalAmountMinor(),
                found.currency(),
                true,
                found.createdAt());
          }
          Booking created =
              Booking.materializeWithLines(
                  idGenerator.nextId(),
                  command.reservationId(),
                  command.customerId(),
                  command.eventId(),
                  command.performanceId(),
                  command.campaignId(),
                  command.lines(),
                  command.checkoutDeadline(),
                  command.cancellationEnabled(),
                  command.cancellationDeadline(),
                  command.checkInClosesAt(),
                  command.lastSellableAt(),
                  now);
          Booking saved = repository.save(created);
          metrics.recordBookingTransition(saved.bookingStatus().name());
          messaging.appendTimeline(
              idGenerator.nextId(),
              saved.id(),
              "BOOKING_MATERIALIZED",
              "Frozen terms locked for reservation " + saved.reservationId(),
              now);
          String canonicalPayload =
              BookingEventPayloadFactory.buildCanonicalBookingEvent(
                  saved, now, true, null, null, null, null);
          messaging.enqueueOutbox(
              idGenerator.nextId(),
              "Booking",
              saved.id(),
              saved.version(),
              "PreparePaymentSession",
              "SQS",
              "payment.commands.fifo",
              "booking:" + saved.id(),
              idGenerator.nextId(),
              opId,
              canonicalPayload,
              now);
          messaging.enqueueOutbox(
              idGenerator.nextId(),
              "Booking",
              saved.id(),
              saved.version(),
              "BookingMaterialized",
              "KAFKA",
              "ticketing.booking.events.v1",
              saved.id().toString(),
              idGenerator.nextId(),
              opId,
              canonicalPayload,
              now);
          return new MaterializeBookingResult(
              saved.id(),
              saved.reservationId(),
              saved.bookingStatus().name(),
              saved.paymentStatus().name(),
              saved.totalAmountMinor(),
              saved.currency(),
              false,
              saved.createdAt());
        });
  }
}
