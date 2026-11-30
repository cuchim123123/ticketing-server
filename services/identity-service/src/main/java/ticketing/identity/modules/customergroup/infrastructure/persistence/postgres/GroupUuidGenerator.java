package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.identity.modules.customergroup.application.ports.outbound.GroupIdGenerator;

public final class GroupUuidGenerator implements GroupIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
