package ticketing.identity.modules.account.application.exceptions;

import java.util.UUID;

public final class UserNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public UserNotFoundException(UUID userId) {
    super("User not found: " + userId);
  }
}
