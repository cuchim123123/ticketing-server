package ticketing.identity.modules.account.application.ports.outbound;

import java.util.UUID;

public interface IdGenerator {
  UUID nextId();
}
