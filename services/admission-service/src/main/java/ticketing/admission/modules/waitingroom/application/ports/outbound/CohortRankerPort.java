package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.util.UUID;

public interface CohortRankerPort {
  String generateCsprngSeedHex();

  long deterministicRankScore(String seedHex, UUID campaignId, UUID entryId);
}
