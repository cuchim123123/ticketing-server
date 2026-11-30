package ticketing.catalog.modules.event.application.exceptions;

public final class EventConflictException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public EventConflictException(String message) {
    super(message);
  }
}
