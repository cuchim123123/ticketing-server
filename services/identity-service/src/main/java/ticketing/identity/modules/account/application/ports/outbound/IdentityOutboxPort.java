package ticketing.identity.modules.account.application.ports.outbound;

import java.time.Instant;
import ticketing.identity.modules.account.domain.aggregates.User;

public interface IdentityOutboxPort {
  void recordUserAccessChanged(User user, Instant occurredAt);
}
