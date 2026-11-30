package ticketing.projection.modules.readmodel.application.queries.getofferavailability;

import java.util.List;
import java.util.UUID;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;

public record GetOfferAvailabilityResult(
    UUID performanceId, long activeGeneration, List<OfferAvailabilityView> offers) {
  public GetOfferAvailabilityResult {
    offers = List.copyOf(offers);
  }
}
