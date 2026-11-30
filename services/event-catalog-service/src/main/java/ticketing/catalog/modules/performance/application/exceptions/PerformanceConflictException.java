package ticketing.catalog.modules.performance.application.exceptions;

public final class PerformanceConflictException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PerformanceConflictException(String message) {
    super(message);
  }
}
