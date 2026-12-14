package ticketing.identity.modules.account.application.commands.suspenduser;

import java.util.Objects;
import java.util.UUID;

public record SuspendUserCommand(UUID userId, String reason) {
  public SuspendUserCommand {
    Objects.requireNonNull(userId, "userId must not be null");
  }
}
