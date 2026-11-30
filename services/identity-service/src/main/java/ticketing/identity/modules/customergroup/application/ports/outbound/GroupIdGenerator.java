package ticketing.identity.modules.customergroup.application.ports.outbound;

import java.util.UUID;

public interface GroupIdGenerator {
  UUID nextId();
}
