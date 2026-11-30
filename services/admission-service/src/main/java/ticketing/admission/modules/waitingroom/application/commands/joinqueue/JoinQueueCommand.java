package ticketing.admission.modules.waitingroom.application.commands.joinqueue;

import java.util.Objects;
import java.util.UUID;

public record JoinQueueCommand(UUID campaignId, UUID customerId) {
  public JoinQueueCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(customerId, "customerId required");
  }
}
