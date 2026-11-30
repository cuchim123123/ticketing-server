package ticketing.catalog.modules.venue.presentation.http.updatevenue;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.venue.application.commands.updatevenue.UpdateVenueCommand;
import ticketing.catalog.modules.venue.application.commands.updatevenue.UpdateVenueHandler;
import ticketing.catalog.modules.venue.application.commands.updatevenue.UpdateVenueResult;

@RestController
public final class UpdateVenueController {
  private final UpdateVenueHandler handler;

  public UpdateVenueController(UpdateVenueHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PatchMapping("/api/v1/admin/venues/{id}")
  public ResponseEntity<UpdateVenueResponse> update(
      @PathVariable("id") UUID venueId, @Valid @RequestBody UpdateVenueRequest req) {
    UpdateVenueResult result =
        handler.handle(
            new UpdateVenueCommand(
                venueId, req.name(), req.address(), req.timezone(), req.status()));
    return ResponseEntity.ok(
        new UpdateVenueResponse(
            result.venueId(),
            result.name(),
            result.address(),
            result.timezone(),
            result.status(),
            result.version()));
  }
}
