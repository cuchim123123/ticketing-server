package ticketing.admission.modules.waitingroom.application.commands.freezecohort;

import java.util.Objects;
import java.util.UUID;

public record FreezeCohortCommand(UUID campaignId) {
  public FreezeCohortCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
  }
}
