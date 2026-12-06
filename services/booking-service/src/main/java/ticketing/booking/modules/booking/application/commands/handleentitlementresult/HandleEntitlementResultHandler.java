package ticketing.booking.modules.booking.application.commands.handleentitlementresult;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.application.models.BookingEventPayloadFactory;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.exceptions.BookingDomainException;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

public final class HandleEntitlementResultHandler {
  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final BookingMetricsPort metrics;

  public HandleEntitlementResultHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, messaging, idGenerator, transactions, clock, BookingMetricsPort.noop());
  }

  public HandleEntitlementResultHandler(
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

  public HandleEntitlementResultResult handle(HandleEntitlementResultCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String type =
        command.resultType() == null ? "" : command.resultType().trim().toUpperCase(Locale.ROOT);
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
                  msgId, "ticketing-service", opId, "EntitlementResult:" + type, now);
          if (!first) {
            return new HandleEntitlementResultResult(
                booking.id(),
                booking.bookingStatus().name(),
                booking.paymentStatus().name(),
                booking.fulfillmentStatus().name(),
                true,
                booking.updatedAt());
          }
          if ("AVAILABLE".equals(type)) {
            Instant verifiedAt =
                command.availableVerifiedAt() != null ? command.availableVerifiedAt() : now;
            booking.markTicketsAvailable(verifiedAt, now);
            Booking saved = repository.save(booking);
            metrics.recordBookingTransition("TICKETS_AVAILABLE");
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "TICKETS_VERIFIED_AVAILABLE",
                "Usable ticket credentials verified AVAILABLE before check-in close K at "
                    + verifiedAt,
                now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BookingTicketsAvailable",
                "KAFKA",
                "ticketing.booking.events.v1",
                saved.id().toString(),
                idGenerator.nextId(),
                opId,
                BookingEventPayloadFactory.buildCanonicalBookingEvent(
                    saved, now, false, verifiedAt, null, null, null),
                now);
            return new HandleEntitlementResultResult(
                saved.id(),
                saved.bookingStatus().name(),
                saved.paymentStatus().name(),
                saved.fulfillmentStatus().name(),
                false,
                saved.updatedAt());
          }
          if ("BLOCKED".equals(type)) {
            booking.markEntitlementBlocked(now);
            Booking saved = repository.save(booking);
            metrics.recordBookingTransition(saved.bookingStatus().name());
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "ENTITLEMENT_BLOCKED_REFUND_TRIGGERED",
                "Ticketing irreversibly BLOCKED entitlement; triggering full refund and inventory restore/retire",
                now);
            writeRefundAndInventoryOutbox(
                messaging, idGenerator, saved, opId, "ENTITLEMENT_BLOCKED", now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BookingRefundPending",
                "KAFKA",
                "ticketing.booking.events.v1",
                saved.id().toString(),
                idGenerator.nextId(),
                opId,
                BookingEventPayloadFactory.buildCanonicalBookingEvent(
                    saved, now, false, null, null, null, "ENTITLEMENT_BLOCKED"),
                now);
            return new HandleEntitlementResultResult(
                saved.id(),
                saved.bookingStatus().name(),
                saved.paymentStatus().name(),
                saved.fulfillmentStatus().name(),
                false,
                saved.updatedAt());
          }
          if ("UNAVAILABLE_AFTER_CLOSE".equals(type)
              || "UNAVAILABLE_AT_CHECKIN_CLOSE".equals(type)) {
            booking.requestExceptionalUnavailableRefund(now);
            Booking saved = repository.save(booking);
            metrics.recordBookingTransition(saved.bookingStatus().name());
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
            messaging.appendTimeline(
                idGenerator.nextId(),
                saved.id(),
                "EXCEPTIONAL_UNAVAILABLE_REFUND_TRIGGERED",
                "No usable accessible ticket entitlement existed before check-in close K; triggering full refund (CV-21)",
                now);
            writeRefundAndInventoryOutbox(
                messaging, idGenerator, saved, opId, "UNAVAILABLE_BEFORE_K", now);
            messaging.enqueueOutbox(
                idGenerator.nextId(),
                "Booking",
                saved.id(),
                saved.version(),
                "BookingRefundPending",
                "KAFKA",
                "ticketing.booking.events.v1",
                saved.id().toString(),
                idGenerator.nextId(),
                opId,
                BookingEventPayloadFactory.buildCanonicalBookingEvent(
                    saved, now, false, null, null, null, "UNAVAILABLE_AFTER_CLOSE"),
                now);
            return new HandleEntitlementResultResult(
                saved.id(),
                saved.bookingStatus().name(),
                saved.paymentStatus().name(),
                saved.fulfillmentStatus().name(),
                false,
                saved.updatedAt());
          }
          throw new BookingDomainException(
              "UNSUPPORTED_ENTITLEMENT_RESULT",
              "Unsupported entitlement result: " + command.resultType());
        });
  }

  private static void writeRefundAndInventoryOutbox(
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      Booking saved,
      UUID correlationId,
      String reason,
      Instant now) {
    String payload =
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
            + BookingEventPayloadFactory.escapeJson(saved.currency())
            + "\",\"reason\":\""
            + BookingEventPayloadFactory.escapeJson(reason)
            + "\"}";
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
        correlationId,
        payload,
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
        correlationId,
        payload,
        now);
  }
}
