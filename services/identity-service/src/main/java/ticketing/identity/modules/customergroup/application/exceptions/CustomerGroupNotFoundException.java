package ticketing.identity.modules.customergroup.application.exceptions;

import java.util.UUID;

public final class CustomerGroupNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public CustomerGroupNotFoundException(UUID groupId) {
    super("Customer group not found: " + groupId);
  }
}
