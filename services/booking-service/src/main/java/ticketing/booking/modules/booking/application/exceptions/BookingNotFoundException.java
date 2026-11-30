package ticketing.booking.modules.booking.application.exceptions;

public final class BookingNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public BookingNotFoundException(String message) {
    super(message);
  }
}
