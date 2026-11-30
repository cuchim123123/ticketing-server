package ticketing.identity.modules.account.application.exceptions;

public final class InvalidSessionException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public InvalidSessionException(String message) {
    super(message);
  }
}
