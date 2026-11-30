package ticketing.identity.modules.account.application.exceptions;

public final class EmailAlreadyRegisteredException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public EmailAlreadyRegisteredException(String email) {
    super("Email is already registered: " + email);
  }
}
