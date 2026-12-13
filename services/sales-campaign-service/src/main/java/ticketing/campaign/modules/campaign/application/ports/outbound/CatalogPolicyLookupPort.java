package ticketing.campaign.modules.campaign.application.ports.outbound;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Outbound lookup port for authoritative performance cutoffs owned by {@code event-catalog-service}
 * (AUD-12). Always invoked outside database write transactions.
 */
public interface CatalogPolicyLookupPort {
  record PerformancePolicyCutoffs(Instant lastSellableAt, Instant checkInClosesAt) {}

  Optional<PerformancePolicyCutoffs> findPerformancePolicyCutoffs(UUID performanceId);
}
