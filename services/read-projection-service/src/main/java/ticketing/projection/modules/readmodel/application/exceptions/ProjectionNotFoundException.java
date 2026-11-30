package ticketing.projection.modules.readmodel.application.exceptions;

public final class ProjectionNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public ProjectionNotFoundException(String message) {
    super(message);
  }
}
