package ticketing.projection.modules.readmodel.domain.exceptions;

public final class ProjectionDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;
  private final String errorCode;

  public ProjectionDomainException(String errorCode, String message) {
    super(message);
    this.errorCode = errorCode;
  }

  public String errorCode() {
    return errorCode;
  }
}
