package ticketing.identity.modules.customergroup.application.exceptions;

import java.util.UUID;

public final class GroupMemberUserNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public GroupMemberUserNotFoundException(UUID customerId) {
    super("Customer user not found: " + customerId);
  }
}
