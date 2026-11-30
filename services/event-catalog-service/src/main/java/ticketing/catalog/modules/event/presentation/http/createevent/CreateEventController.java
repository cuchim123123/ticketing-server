package ticketing.catalog.modules.event.presentation.http.createevent;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.event.application.commands.createevent.CreateEventCommand;
import ticketing.catalog.modules.event.application.commands.createevent.CreateEventHandler;
import ticketing.catalog.modules.event.application.commands.createevent.CreateEventResult;

@RestController
public final class CreateEventController {
  private final CreateEventHandler handler;

  public CreateEventController(CreateEventHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admin/events")
  public ResponseEntity<CreateEventResponse> create(@Valid @RequestBody CreateEventRequest req) {
    CreateEventResult result =
        handler.handle(new CreateEventCommand(req.slug(), req.title(), req.description()));
    return ResponseEntity.created(URI.create("/api/v1/events/" + result.eventId()))
        .body(
            new CreateEventResponse(
                result.eventId(),
                result.slug(),
                result.title(),
                result.description(),
                result.status(),
                result.version(),
                result.createdAt()));
  }
}
