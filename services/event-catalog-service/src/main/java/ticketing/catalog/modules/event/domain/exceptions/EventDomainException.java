package ticketing.catalog.modules.event.domain.exceptions;

public final class EventDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public EventDomainException(String message) {
    super(message);
  }
}
