package ticketing.admission.modules.waitingroom.application.commands.issuegrants;

import java.util.Objects;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;

public record IssueGrantsCommand(UUID campaignId, CapacitySignals signals) {
  public IssueGrantsCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(signals, "signals required");
  }
}
