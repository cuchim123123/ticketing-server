package ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions;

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
import ticketing.booking.modules.booking.domain.valueobjects.FulfillmentStatus;
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

/**
 * Automatic check-in close cutoff-K exceptional-refund sweeper (CV-21 / CV-22 / ISS-012). Paid
 * bookings that never reached verified AVAILABLE before check-in close K are blocked and refunded
 * automatically, while bookings verified AVAILABLE before K remain non-refundable no-shows.
 */
public final class SweepCheckInCloseExceptionsHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public SweepCheckInCloseExceptionsHandler(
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

  public SweepCheckInCloseExceptionsResult handle(SweepCheckInCloseExceptionsCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    int refunded =
        transactions.execute(
            () -> {
              List<Booking> candidates =
                  repository.findUnavailableAtCheckInCloseBookings(now, command.batchLimit());
              int count = 0;
              for (Booking candidate : candidates) {
                Booking booking = repository.findByIdForUpdate(candidate.id()).orElse(candidate);
                if (booking.bookingStatus() != BookingStatus.CONFIRMED
                    || booking.paymentStatus() != PaymentStatus.COLLECTED
                    || booking.fulfillmentStatus() == FulfillmentStatus.AVAILABLE
                    || booking.availableVerifiedAt() != null
                    || now.isBefore(booking.checkInClosesAt())) {
                  continue;
                }
                booking.requestExceptionalUnavailableRefund(now);
                Booking saved = repository.save(booking);
                if (repository.findCancellationIntent(saved.id()).isEmpty()) {
                  repository.saveCancellationIntent(
                      new CancellationIntent(
                          idGenerator.nextId(),
                          saved.id(),
                          CancellationIntentType.EXCEPTIONAL_UNAVAILABLE_REFUND,
                          now,
                          "NO_USABLE_ENTITLEMENT_BEFORE_K",
                          true));
                }
                UUID opId = idGenerator.nextId();
                messaging.appendTimeline(
                    idGenerator.nextId(),
                    saved.id(),
                    "EXCEPTIONAL_UNAVAILABLE_REFUND_TRIGGERED",
                    "Cutoff K reached without verified AVAILABLE tickets; blocking entitlement and triggering full refund (CV-21)",
                    now);
                String blockPayload =
                    "{\"bookingId\":\""
                        + saved.id()
                        + "\",\"performanceId\":\""
                        + saved.performanceId()
                        + "\",\"customerId\":\""
                        + saved.customerId()
                        + "\",\"cancellationType\":\"EXCEPTIONAL_K\",\"reason\":\"NO_USABLE_ENTITLEMENT_BEFORE_K\"}";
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
                    opId,
                    blockPayload,
                    now);
                String refundPayload =
                    "{\"bookingId\":\""
                        + saved.id()
                        + "\",\"reservationId\":\""
                        + saved.reservationId()
                        + "\",\"performanceId\":\""
                        + saved.performanceId()
                        + "\",\"amountMinor\":"
                        + saved.totalAmountMinor()
                        + ",\"amountMinorUnits\":"
                        + saved.totalAmountMinor()
                        + ",\"currency\":\""
                        + saved.currency()
                        + "\",\"reason\":\"UNAVAILABLE_BEFORE_K\"}";
                messaging.enqueueOutbox(
                    idGenerator.nextId(),
                    "Booking",
                    saved.id(),
                    saved.version(),
                    "RequestFullRefund",
                    "SQS",
                    "payment.commands.fifo",
                    "booking:" + saved.id(),
                    idGenerator.nextId(),
                    opId,
                    refundPayload,
                    now);
                messaging.enqueueOutbox(
                    idGenerator.nextId(),
                    "Booking",
                    saved.id(),
                    saved.version(),
                    "RestoreOrRetireInventory",
                    "SQS",
                    "inventory.commands.fifo",
                    "reservation:" + saved.reservationId(),
                    idGenerator.nextId(),
                    opId,
                    refundPayload,
                    now);
                count++;
              }
              return count;
            });
    return new SweepCheckInCloseExceptionsResult(refunded);
  }
}
