package ticketing.identity.modules.account.domain.exceptions;

public class IdentityDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public IdentityDomainException(String message) {
    super(message);
  }
}
