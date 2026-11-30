package ticketing.admission.modules.waitingroom.application.commands.issuegrants;

import java.util.List;
import java.util.UUID;

public record IssueGrantsResult(
    UUID campaignId, int issuedCount, List<UUID> grantIds, String roomStatus) {
  public IssueGrantsResult {
    grantIds = grantIds == null ? List.of() : List.copyOf(grantIds);
  }
}
