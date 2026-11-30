package ticketing.catalog.modules.event.presentation.http.updateevent;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.event.application.commands.updateevent.UpdateEventCommand;
import ticketing.catalog.modules.event.application.commands.updateevent.UpdateEventHandler;
import ticketing.catalog.modules.event.application.commands.updateevent.UpdateEventResult;

@RestController
public final class UpdateEventController {
  private final UpdateEventHandler handler;

  public UpdateEventController(UpdateEventHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PatchMapping("/api/v1/admin/events/{id}")
  public UpdateEventResponse update(
      @PathVariable("id") UUID eventId, @Valid @RequestBody UpdateEventRequest req) {
    UpdateEventResult result =
        handler.handle(
            new UpdateEventCommand(
                eventId, req.slug(), req.title(), req.description(), req.status()));
    return new UpdateEventResponse(
        result.eventId(),
        result.slug(),
        result.title(),
        result.description(),
        result.status(),
        result.version(),
        result.updatedAt());
  }
}
