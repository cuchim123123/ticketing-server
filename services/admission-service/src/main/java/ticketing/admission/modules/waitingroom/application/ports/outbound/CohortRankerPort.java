package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface CohortRankerPort {
  String generateCsprngSeedHex();

  long deterministicRankScore(String seedHex, UUID campaignId, UUID entryId);

  default Map<UUID, Long> scoreBatch(String seedHex, UUID campaignId, List<UUID> entryIds) {
    Map<UUID, Long> scores = new LinkedHashMap<>(entryIds.size());
    for (UUID entryId : entryIds) {
      scores.put(entryId, deterministicRankScore(seedHex, campaignId, entryId));
    }
    return scores;
  }
}
