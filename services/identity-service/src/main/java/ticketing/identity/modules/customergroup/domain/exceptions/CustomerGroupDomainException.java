package ticketing.identity.modules.customergroup.domain.exceptions;

public final class CustomerGroupDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public CustomerGroupDomainException(String message) {
    super(message);
  }
}
