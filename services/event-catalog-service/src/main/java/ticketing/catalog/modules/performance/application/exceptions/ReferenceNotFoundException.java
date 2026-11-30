package ticketing.catalog.modules.performance.application.exceptions;

public final class ReferenceNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public ReferenceNotFoundException(String message) {
    super(message);
  }
}
