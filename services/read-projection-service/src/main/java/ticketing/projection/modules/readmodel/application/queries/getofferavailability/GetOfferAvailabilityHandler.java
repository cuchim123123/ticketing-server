package ticketing.projection.modules.readmodel.application.queries.getofferavailability;

import java.util.Objects;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

public final class GetOfferAvailabilityHandler {
  private final ProjectionStorePort store;

  public GetOfferAvailabilityHandler(ProjectionStorePort store) {
    this.store = Objects.requireNonNull(store, "store required");
  }

  public GetOfferAvailabilityResult handle(GetOfferAvailabilityQuery query) {
    Objects.requireNonNull(query, "query required");
    long gen = store.activeGeneration();
    return new GetOfferAvailabilityResult(
        query.performanceId(),
        gen,
        store.listAvailabilityForPerformance(gen, query.performanceId()));
  }
}
