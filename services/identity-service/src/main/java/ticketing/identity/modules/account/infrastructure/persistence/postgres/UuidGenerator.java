package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.identity.modules.account.application.ports.outbound.IdGenerator;

public final class UuidGenerator implements IdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
