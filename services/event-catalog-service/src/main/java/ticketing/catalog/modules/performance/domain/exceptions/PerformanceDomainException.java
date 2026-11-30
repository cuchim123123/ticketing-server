package ticketing.catalog.modules.performance.domain.exceptions;

public final class PerformanceDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PerformanceDomainException(String message) {
    super(message);
  }
}
