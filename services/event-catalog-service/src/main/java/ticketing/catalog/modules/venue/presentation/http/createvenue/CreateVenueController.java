package ticketing.catalog.modules.venue.presentation.http.createvenue;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.venue.application.commands.createvenue.CreateVenueCommand;
import ticketing.catalog.modules.venue.application.commands.createvenue.CreateVenueHandler;
import ticketing.catalog.modules.venue.application.commands.createvenue.CreateVenueResult;

@RestController
public final class CreateVenueController {
  private final CreateVenueHandler handler;

  public CreateVenueController(CreateVenueHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/admin/venues")
  public ResponseEntity<CreateVenueResponse> create(@Valid @RequestBody CreateVenueRequest req) {
    CreateVenueResult result =
        handler.handle(new CreateVenueCommand(req.name(), req.address(), req.timezone()));
    return ResponseEntity.created(URI.create("/api/v1/venues/" + result.venueId()))
        .body(
            new CreateVenueResponse(
                result.venueId(),
                result.name(),
                result.address(),
                result.timezone(),
                result.status(),
                result.version()));
  }
}
