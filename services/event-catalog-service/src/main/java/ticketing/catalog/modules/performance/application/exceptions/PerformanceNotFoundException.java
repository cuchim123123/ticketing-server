package ticketing.catalog.modules.performance.application.exceptions;

public final class PerformanceNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PerformanceNotFoundException(String message) {
    super(message);
  }
}
