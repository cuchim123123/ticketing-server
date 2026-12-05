package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.util.UUID;

@Entity
@Table(name = "booking_lines")
public class BookingLineJpaEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "booking_id", nullable = false)
  private UUID bookingId;

  @Column(name = "line_index", nullable = false)
  private int lineIndex;

  @Column(name = "offer_id", nullable = false)
  private UUID offerId;

  @Column(name = "category_id", nullable = false)
  private UUID categoryId;

  @Column(name = "quantity", nullable = false)
  private int quantity;

  @Column(name = "unit_price_minor", nullable = false)
  private long unitPriceMinor;

  @Column(name = "line_total_minor", nullable = false)
  private long lineTotalMinor;

  @Column(name = "currency", nullable = false, length = 3)
  private String currency;

  protected BookingLineJpaEntity() {}

  public BookingLineJpaEntity(
      UUID id,
      UUID bookingId,
      int lineIndex,
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinor,
      long lineTotalMinor,
      String currency) {
    this.id = id;
    this.bookingId = bookingId;
    this.lineIndex = lineIndex;
    this.offerId = offerId;
    this.categoryId = categoryId;
    this.quantity = quantity;
    this.unitPriceMinor = unitPriceMinor;
    this.lineTotalMinor = lineTotalMinor;
    this.currency = currency;
  }

  public UUID getId() {
    return id;
  }

  public UUID getBookingId() {
    return bookingId;
  }

  public int getLineIndex() {
    return lineIndex;
  }

  public UUID getOfferId() {
    return offerId;
  }

  public UUID getCategoryId() {
    return categoryId;
  }

  public int getQuantity() {
    return quantity;
  }

  public long getUnitPriceMinor() {
    return unitPriceMinor;
  }

  public long getLineTotalMinor() {
    return lineTotalMinor;
  }

  public String getCurrency() {
    return currency;
  }
}
