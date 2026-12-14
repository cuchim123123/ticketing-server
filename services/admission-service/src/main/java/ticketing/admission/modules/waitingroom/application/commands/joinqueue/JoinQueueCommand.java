package ticketing.admission.modules.waitingroom.application.commands.joinqueue;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public record JoinQueueCommand(UUID campaignId, UUID customerId, Set<String> customerGroupIds) {
  public JoinQueueCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(customerId, "customerId required");
    customerGroupIds = customerGroupIds == null ? Set.of() : Set.copyOf(customerGroupIds);
  }

  public JoinQueueCommand(UUID campaignId, UUID customerId) {
    this(campaignId, customerId, Set.of());
  }
}
