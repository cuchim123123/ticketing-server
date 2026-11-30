package ticketing.projection.modules.readmodel.application.exceptions;

public final class ProjectionAccessDeniedException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public ProjectionAccessDeniedException(String message) {
    super(message);
  }
}
