package ticketing.identity.modules.customergroup.application.exceptions;

public final class DuplicateCustomerGroupNameException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public DuplicateCustomerGroupNameException(String name) {
    super("Customer group name already exists: " + name);
  }
}
