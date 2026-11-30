package ticketing.projection.modules.readmodel.domain.policies;

import java.util.List;
import ticketing.projection.modules.readmodel.domain.valueobjects.LaneOfferStock;

/**
 * Exact per-offer availability policy: sum_lanes min(availableSourceStock_lane,
 * remainingOfferQuota_lane) (uncapped offers use availableSourceStock_lane). Shared general stock
 * across offers is computed independently per offer and never summed additively across offers.
 */
public final class OfferAvailabilityPolicy {
  public int computeOfferAvailable(List<LaneOfferStock> lanes) {
    if (lanes == null || lanes.isEmpty()) {
      return 0;
    }
    int total = 0;
    for (LaneOfferStock lane : lanes) {
      total += lane.effectiveLaneAvailable();
    }
    return total;
  }
}
