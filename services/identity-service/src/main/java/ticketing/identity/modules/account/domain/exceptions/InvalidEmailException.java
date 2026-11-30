package ticketing.identity.modules.account.domain.exceptions;

public final class InvalidEmailException extends IdentityDomainException {
  private static final long serialVersionUID = 1L;

  public InvalidEmailException(String message) {
    super(message);
  }
}
