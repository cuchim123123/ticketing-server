package ticketing.projection.modules.readmodel.presentation.http.getofferavailability;

import java.util.List;
import java.util.UUID;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;

public record GetOfferAvailabilityResponse(
    UUID performanceId, long activeGeneration, List<OfferAvailabilityView> offers) {
  public GetOfferAvailabilityResponse {
    offers = List.copyOf(offers);
  }
}
