package ticketing.booking.modules.booking.application.commands.materializebooking;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;

public record MaterializeBookingCommand(
    UUID messageId,
    UUID operationId,
    UUID reservationId,
    UUID customerId,
    UUID eventId,
    UUID performanceId,
    UUID campaignId,
    UUID offerId,
    UUID categoryId,
    int quantity,
    long unitPriceMinor,
    String currency,
    Instant checkoutDeadline,
    boolean cancellationEnabled,
    Instant cancellationDeadline,
    Instant checkInClosesAt,
    Instant lastSellableAt,
    List<BookingLine> lines) {

  public MaterializeBookingCommand {
    lines =
        (lines == null || lines.isEmpty())
            ? List.of(new BookingLine(0, offerId, categoryId, quantity, unitPriceMinor, currency))
            : List.copyOf(lines);
  }

  public MaterializeBookingCommand(
      UUID messageId,
      UUID operationId,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      String currency,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      List<BookingLine> lines) {
    this(
        messageId,
        operationId,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        offerId,
        categoryId,
        quantity,
        unitPriceMinor,
        currency,
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        null,
        lines);
  }

  public MaterializeBookingCommand(
      UUID messageId,
      UUID operationId,
      UUID reservationId,
      UUID customerId,
      UUID eventId,
      UUID performanceId,
      UUID campaignId,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      String currency,
      Instant checkoutDeadline,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt) {
    this(
        messageId,
        operationId,
        reservationId,
        customerId,
        eventId,
        performanceId,
        campaignId,
        offerId,
        categoryId,
        quantity,
        unitPriceMinor,
        currency,
        checkoutDeadline,
        cancellationEnabled,
        cancellationDeadline,
        checkInClosesAt,
        null,
        List.of(new BookingLine(0, offerId, categoryId, quantity, unitPriceMinor, currency)));
  }
}
