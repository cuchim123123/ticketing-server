package ticketing.booking.modules.booking.application.commands.handleorganizercancellation;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.booking.modules.booking.application.models.BookingEventPayloadFactory;
import ticketing.booking.modules.booking.application.models.OrganizerCancellationCursor;
import ticketing.booking.modules.booking.application.ports.outbound.BookingIdGenerator;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMetricsPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

/**
 * Chunked organizer performance cancellation saga handler (CV-15 / AUD-03 / AUD-05). Persists
 * durable keyset cursor progress in {@code organizer_cancellation_cursors} per page transaction and
 * records {@code inbox_events} ONLY inside the final page transaction when all bookings for the
 * performance have been processed, so a crash mid-sweep resumes cleanly on SQS redelivery.
 */
public final class HandleOrganizerCancellationHandler {
  private static final int DEFAULT_PAGE_SIZE = 200;

  private final BookingRepository repository;
  private final BookingMessagingPort messaging;
  private final BookingIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final BookingMetricsPort metrics;
  private final int pageSize;

  public HandleOrganizerCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(
        repository,
        messaging,
        idGenerator,
        transactions,
        clock,
        BookingMetricsPort.noop(),
        DEFAULT_PAGE_SIZE);
  }

  public HandleOrganizerCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics) {
    this(repository, messaging, idGenerator, transactions, clock, metrics, DEFAULT_PAGE_SIZE);
  }

  public HandleOrganizerCancellationHandler(
      BookingRepository repository,
      BookingMessagingPort messaging,
      BookingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock,
      BookingMetricsPort metrics,
      int pageSize) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.messaging = Objects.requireNonNull(messaging, "messaging required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.metrics = Objects.requireNonNull(metrics, "metrics required");
    this.pageSize = Math.max(1, pageSize);
  }

  public HandleOrganizerCancellationResult handle(HandleOrganizerCancellationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "ORGANIZER_CANCELLED_PERFORMANCE"
            : BookingEventPayloadFactory.escapeJson(command.reason().trim());

    int totalAffected = 0;
    int totalRefunds = 0;
    int totalUnpaidClosures = 0;

    while (true) {
      PageProgress page =
          transactions.execute(
              () -> {
                Optional<OrganizerCancellationCursor> existingCursor =
                    messaging.findOrganizerCancellationCursorForUpdate(command.performanceId());
                if (existingCursor.isPresent()
                    && existingCursor.get().completed()
                    && existingCursor.get().operationId().equals(opId)) {
                  return new PageProgress(0, 0, 0, true, true);
                }
                UUID afterId =
                    existingCursor
                        .filter(c -> c.operationId().equals(opId) && !c.completed())
                        .map(OrganizerCancellationCursor::lastBookingId)
                        .orElse(null);

                List<Booking> bookings =
                    repository.findByPerformanceIdPage(command.performanceId(), afterId, pageSize);
                int refunds = 0;
                int unpaidClosures = 0;
                UUID lastId = afterId;
                for (Booking candidate : bookings) {
                  lastId = candidate.id();
                  Booking booking = repository.findByIdForUpdate(candidate.id()).orElse(candidate);
                  if (booking.bookingStatus() == BookingStatus.UNPAID_CLOSED
                      || booking.bookingStatus() == BookingStatus.REFUNDED
                      || booking.bookingStatus() == BookingStatus.CANCELLATION_PENDING
                      || booking.bookingStatus() == BookingStatus.REFUND_PENDING
                      || booking.bookingStatus() == BookingStatus.CANCELLED) {
                    continue;
                  }
                  booking.initiateOrganizerCancellation(now);
                  Booking saved = repository.save(booking);
                  metrics.recordBookingTransition(saved.bookingStatus().name());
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
                        "booking:" + saved.id(),
                        idGenerator.nextId(),
                        opId,
                        "{\"bookingId\":\""
                            + saved.id()
                            + "\",\"performanceId\":\""
                            + saved.performanceId()
                            + "\",\"customerId\":\""
                            + saved.customerId()
                            + "\",\"cancellationType\":\"ORGANIZER\",\"reason\":\""
                            + reason
                            + "\"}",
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
                        idGenerator.nextId(),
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
                      "Organizer cancelled performance "
                          + command.performanceId()
                          + " ("
                          + reason
                          + ")",
                      now);
                }

                boolean isFinalPage = bookings.size() < pageSize;
                messaging.saveOrganizerCancellationCursor(
                    command.performanceId(), opId, lastId, isFinalPage, now);
                if (isFinalPage) {
                  boolean firstInbox =
                      messaging.recordInboxOnce(
                          msgId,
                          "event-catalog-service",
                          opId,
                          "StartOrganizerCancellationRefunds",
                          now);
                  if (!firstInbox && bookings.isEmpty()) {
                    return new PageProgress(0, 0, 0, true, true);
                  }
                }
                return new PageProgress(
                    bookings.size(), refunds, unpaidClosures, isFinalPage, false);
              });

      if (page.duplicate()) {
        return new HandleOrganizerCancellationResult(command.performanceId(), 0, 0, 0, true);
      }
      totalAffected += page.count();
      totalRefunds += page.refunds();
      totalUnpaidClosures += page.unpaidClosures();
      if (page.done()) {
        break;
      }
    }
    return new HandleOrganizerCancellationResult(
        command.performanceId(), totalAffected, totalRefunds, totalUnpaidClosures, false);
  }

  private record PageProgress(
      int count, int refunds, int unpaidClosures, boolean done, boolean duplicate) {}
}
