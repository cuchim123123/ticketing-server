package ticketing.booking.modules.booking.domain.exceptions;

public final class BookingDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;
  private final String errorCode;

  public BookingDomainException(String errorCode, String message) {
    super(message);
    this.errorCode = errorCode;
  }

  public String errorCode() {
    return errorCode;
  }
}
