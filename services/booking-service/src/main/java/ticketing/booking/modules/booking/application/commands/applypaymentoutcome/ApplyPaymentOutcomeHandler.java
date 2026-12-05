package ticketing.booking.modules.booking.application.commands.applypaymentoutcome;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.exceptions.BookingDomainException;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class ApplyPaymentOutcomeHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ApplyPaymentOutcomeHandler(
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

  public ApplyPaymentOutcomeResult handle(ApplyPaymentOutcomeCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String outcome =
        command.outcomeType() == null ? "" : command.outcomeType().trim().toUpperCase(Locale.ROOT);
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
                  msgId, "payment-integration-service", opId, "PaymentOutcome:" + outcome, now);
          if (!first) {
            return new ApplyPaymentOutcomeResult(
                booking.id(),
                booking.bookingStatus().name(),
                booking.paymentStatus().name(),
                booking.fulfillmentStatus().name(),
                true,
                false,
                booking.updatedAt());
          }
          boolean honoredWithdrawal = false;
          if ("COLLECTED".equals(outcome)) {
            CancellationIntent intent =
                repository.findCancellationIntent(booking.id()).orElse(null);
            honoredWithdrawal = booking.applyVerifiedCollection(intent, now);
            Booking saved = repository.save(booking);
            if (honoredWithdrawal && intent != null) {
              intent.markHonored();
              repository.saveCancellationIntent(intent);
              boolean isOrganizer =
                  intent.intentType() == CancellationIntentType.ORGANIZER_CANCELLATION;
              String cancelType = isOrganizer ? "ORGANIZER" : "WITHDRAWAL_PRECEDED_COLLECTION";
              String cancelReason =
                  isOrganizer
                      ? "ORGANIZER_CANCELLED_PERFORMANCE"
                      : "WITHDRAWAL_PRECEDED_LATE_COLLECTION";
              messaging.appendTimeline(
                  idGenerator.nextId(),
                  saved.id(),
                  isOrganizer
                      ? "LATE_COLLECTION_ORGANIZER_CANCELLATION_HONORED"
                      : "LATE_COLLECTION_WITHDRAWAL_HONORED",
                  isOrganizer
                      ? "Verified collection arrived after organizer performance cancellation; blocking entitlement for full refund"
                      : "Verified collection arrived after eligible unpaid withdrawal; blocking entitlement for refund (CV-25)",
                  now);
              String payload =
                  "{\"bookingId\":\""
                      + saved.id()
                      + "\",\"reservationId\":\""
                      + saved.reservationId()
                      + "\",\"performanceId\":\""
                      + saved.performanceId()
                      + "\",\"customerId\":\""
                      + saved.customerId()
                      + "\",\"cancellationType\":\""
                      + cancelType
                      + "\",\"reason\":\""
                      + cancelReason
                      + "\"}";
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "CommitReservation",
                  "SQS",
                  "inventory.commands.fifo",
                  "performance:" + saved.performanceId(),
                  opId,
                  opId,
                  payload,
                  now);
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
                  payload,
                  now);
            } else {
              messaging.appendTimeline(
                  idGenerator.nextId(),
                  saved.id(),
                  "PAYMENT_VERIFIED_CONFIRMED",
                  "Authoritative payment verification confirmed booking; committing inventory & issuing tickets",
                  now);
              StringBuilder linesJson = new StringBuilder("[");
              boolean firstLine = true;
              for (var line : saved.lines()) {
                if (!firstLine) {
                  linesJson.append(',');
                }
                firstLine = false;
                linesJson
                    .append("{\"lineIndex\":")
                    .append(line.lineIndex())
                    .append(",\"offerId\":\"")
                    .append(line.offerId())
                    .append("\",\"categoryId\":\"")
                    .append(line.categoryId())
                    .append("\",\"quantity\":")
                    .append(line.quantity())
                    .append(",\"unitPriceMinor\":")
                    .append(line.unitPriceMinor())
                    .append(",\"currency\":\"")
                    .append(line.currency())
                    .append("\"}");
              }
              linesJson.append(']');
              String payload =
                  "{\"bookingId\":\""
                      + saved.id()
                      + "\",\"reservationId\":\""
                      + saved.reservationId()
                      + "\",\"performanceId\":\""
                      + saved.performanceId()
                      + "\",\"categoryId\":\""
                      + saved.categoryId()
                      + "\",\"customerId\":\""
                      + saved.customerId()
                      + "\",\"quantity\":"
                      + saved.quantity()
                      + ",\"lines\":"
                      + linesJson
                      + "}";
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "CommitReservation",
                  "SQS",
                  "inventory.commands.fifo",
                  "performance:" + saved.performanceId(),
                  opId,
                  opId,
                  payload,
                  now);
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "IssueTickets",
                  "SQS",
                  "ticketing.commands.fifo",
                  "performance:" + saved.performanceId(),
                  opId,
                  opId,
                  payload,
                  now);
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "FinalizeReservationGuard",
                  "SQS",
                  "inventory.commands.fifo",
                  "performance:" + saved.performanceId(),
                  opId,
                  opId,
                  payload,
                  now);
              messaging.enqueueOutbox(
                  idGenerator.nextId(),
                  "Booking",
                  saved.id(),
                  saved.version(),
                  "BookingConfirmed",
                  "KAFKA",
                  "booking.events",
                  saved.id().toString(),
                  opId,
                  opId,
                  payload,
                  now);
            }
            return new ApplyPaymentOutcomeResult(
                saved.id(),
                saved.bookingStatus().name(),
                saved.paymentStatus().name(),
                saved.fulfillmentStatus().name(),
                false,
                honoredWithdrawal,
                saved.updatedAt());
          }
          if ("RELEASE_AUTHORIZED".equals(outcome)) {
            booking.applyReleaseAuthorization(command.releaseAuthorizationId(), now);
            Booking saved = repository.save(booking);
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "SAFE_RELEASE_AUTHORIZED",
                "Durable ReleaseAuthorization " + command.releaseAuthorizationId() + " applied",
                now);
            String payload =
                "{\"bookingId\":\""
                    + saved.id()
                    + "\",\"reservationId\":\""
                    + saved.reservationId()
                    + "\",\"performanceId\":\""
                    + saved.performanceId()
                    + "\",\"releaseAuthorizationId\":\""
                    + command.releaseAuthorizationId()
                    + "\"}";
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "ReleaseReservation",
                "SQS",
                "inventory.commands.fifo",
                "performance:" + saved.performanceId(),
                opId,
                opId,
                payload,
                now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BookingClosedUnpaid",
                "KAFKA",
                "booking.events",
                saved.id().toString(),
                opId,
                opId,
                payload,
                now);
            return new ApplyPaymentOutcomeResult(
                saved.id(),
                saved.bookingStatus().name(),
                saved.paymentStatus().name(),
                saved.fulfillmentStatus().name(),
                false,
                false,
                saved.updatedAt());
          }
          if ("QUARANTINED".equals(outcome)) {
            booking.quarantine(now);
            Booking saved = repository.save(booking);
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "BOOKING_QUARANTINED",
                "Unresolved payment outcome quarantined; inventory NOT released (CV-08/18/19)",
                now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BookingQuarantined",
                "KAFKA",
                "booking.events",
                saved.id().toString(),
                opId,
                opId,
                "{\"bookingId\":\"" + saved.id() + "\",\"status\":\"QUARANTINED\"}",
                now);
            return new ApplyPaymentOutcomeResult(
                saved.id(),
                saved.bookingStatus().name(),
                saved.paymentStatus().name(),
                saved.fulfillmentStatus().name(),
                false,
                false,
                saved.updatedAt());
          }
          throw new BookingDomainException(
              "UNSUPPORTED_PAYMENT_OUTCOME",
              "Unsupported payment outcome: " + command.outcomeType());
        });
  }
}
