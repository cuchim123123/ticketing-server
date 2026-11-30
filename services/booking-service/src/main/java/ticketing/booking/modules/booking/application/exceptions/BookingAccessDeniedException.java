package ticketing.booking.modules.booking.application.exceptions;

public final class BookingAccessDeniedException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public BookingAccessDeniedException(String message) {
    super(message);
  }
}
