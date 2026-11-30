package ticketing.projection.modules.readmodel.presentation.http.applycatalogevent;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventResult;

@RestController
public final class ApplyCatalogEventController {
  private final ApplyCatalogEventHandler handler;

  public ApplyCatalogEventController(ApplyCatalogEventHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/projections/events/catalog")
  public ResponseEntity<ApplyCatalogEventResponse> apply(
      @Valid @RequestBody ApplyCatalogEventRequest request) {
    ApplyCatalogEventResult res =
        handler.handle(
            new ApplyCatalogEventCommand(
                request.eventId(),
                request.sourceEventId(),
                request.slug(),
                request.title(),
                request.status(),
                request.sourceVersion()));
    return ResponseEntity.ok(
        new ApplyCatalogEventResponse(
            res.sourceEventId(), res.applied(), res.duplicateEvent(), res.activeGeneration()));
  }
}
