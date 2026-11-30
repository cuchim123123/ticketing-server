package ticketing.identity.modules.account.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.identity.modules.account.application.models.UserSummary;

public interface AccountReadPort {
  Optional<UserSummary> findSummaryById(UUID userId);

  List<UserSummary> listAllSummaries();

  Set<UUID> findActiveGroupIdsByUserId(UUID userId);
}
