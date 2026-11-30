package ticketing.catalog.modules.event.application.exceptions;

public final class EventNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public EventNotFoundException(String message) {
    super(message);
  }
}
