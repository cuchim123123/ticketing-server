package ticketing.booking.modules.booking.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;
import ticketing.booking.modules.booking.domain.exceptions.BookingDomainException;

public record BookingLine(
    int lineIndex,
    UUID offerId,
    UUID categoryId,
    int quantity,
    long unitPriceMinor,
    String currency) {
  public BookingLine {
    if (lineIndex < 0) {
      throw new BookingDomainException("INVALID_LINE_INDEX", "lineIndex must be >= 0");
    }
    Objects.requireNonNull(offerId, "offerId required");
    Objects.requireNonNull(categoryId, "categoryId required");
    if (quantity <= 0) {
      throw new BookingDomainException("INVALID_QUANTITY", "line quantity must be > 0");
    }
    if (unitPriceMinor < 0) {
      throw new BookingDomainException("INVALID_AMOUNT", "line unitPriceMinor must be >= 0");
    }
    if (currency == null || currency.isBlank()) {
      throw new BookingDomainException("INVALID_CURRENCY", "line currency required");
    }
    currency = currency.trim();
  }

  public long lineTotalMinor() {
    return Math.multiplyExact(unitPriceMinor, quantity);
  }
}
