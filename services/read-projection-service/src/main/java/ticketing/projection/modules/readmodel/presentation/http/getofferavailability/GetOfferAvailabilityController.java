package ticketing.projection.modules.readmodel.presentation.http.getofferavailability;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.queries.getofferavailability.GetOfferAvailabilityHandler;
import ticketing.projection.modules.readmodel.application.queries.getofferavailability.GetOfferAvailabilityQuery;

@RestController
public final class GetOfferAvailabilityController {
  private final GetOfferAvailabilityHandler handler;

  public GetOfferAvailabilityController(GetOfferAvailabilityHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/public/performances/{performanceId}/availability")
  public ResponseEntity<GetOfferAvailabilityResponse> getAvailability(
      @PathVariable UUID performanceId) {
    var res = handler.handle(new GetOfferAvailabilityQuery(performanceId));
    return ResponseEntity.ok(
        new GetOfferAvailabilityResponse(
            res.performanceId(), res.activeGeneration(), res.offers()));
  }
}
