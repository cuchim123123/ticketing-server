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

/**
 * Chunked organizer performance cancellation saga handler (CV-15 / ISS-026). Processes bookings in
 * bounded keyset-paginated transactions (200 rows/tx) to prevent stadium-scale JVM OOM and lock
 * timeouts.
 */
public final class HandleOrganizerCancellationHandler {
  private static final int PAGE_SIZE = 200;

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
            : escapeJson(command.reason().trim());

    boolean first =
        transactions.execute(
            () ->
                messaging.recordInboxOnce(
                    msgId,
                    "event-catalog-service",
                    opId,
                    "StartOrganizerCancellationRefunds",
                    now));
    if (!first) {
      return new HandleOrganizerCancellationResult(command.performanceId(), 0, 0, 0, true);
    }

    int totalAffected = 0;
    int totalRefunds = 0;
    int totalUnpaidClosures = 0;
    UUID cursor = null;

    while (true) {
      UUID afterId = cursor;
      PageProgress page =
          transactions.execute(
              () -> {
                List<Booking> bookings =
                    repository.findByPerformanceIdPage(command.performanceId(), afterId, PAGE_SIZE);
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
                      "Organizer cancelled performance "
                          + command.performanceId()
                          + " ("
                          + reason
                          + ")",
                      now);
                }
                return new PageProgress(bookings.size(), refunds, unpaidClosures, lastId);
              });
      totalAffected += page.count();
      totalRefunds += page.refunds();
      totalUnpaidClosures += page.unpaidClosures();
      cursor = page.lastId();
      if (page.count() < PAGE_SIZE) {
        break;
      }
    }
    return new HandleOrganizerCancellationResult(
        command.performanceId(), totalAffected, totalRefunds, totalUnpaidClosures, false);
  }

  private record PageProgress(int count, int refunds, int unpaidClosures, UUID lastId) {}

  private static String escapeJson(String raw) {
    StringBuilder out = new StringBuilder(raw.length() + 8);
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      switch (c) {
        case '\\' -> out.append("\\\\");
        case '"' -> out.append("\\\"");
        case '\n' -> out.append("\\n");
        case '\r' -> out.append("\\r");
        case '\t' -> out.append("\\t");
        default -> {
          if (c >= 0x20) {
            out.append(c);
          }
        }
      }
    }
    return out.toString();
  }
}
