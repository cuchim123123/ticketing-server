package ticketing.identity.modules.account.application.ports.outbound;

import java.time.Instant;
import ticketing.identity.modules.account.domain.aggregates.User;

public interface IdentityOutboxPort {
  void recordUserRegistered(User user, Instant occurredAt);

  void recordUserAccessChanged(User user, Instant occurredAt);

  void recordUserSuspended(User user, Instant occurredAt);
}
