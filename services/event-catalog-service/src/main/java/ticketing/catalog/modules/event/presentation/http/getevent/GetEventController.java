package ticketing.catalog.modules.event.presentation.http.getevent;

import java.util.Objects;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.event.application.queries.getevent.GetEventHandler;
import ticketing.catalog.modules.event.application.queries.getevent.GetEventQuery;
import ticketing.catalog.modules.event.application.queries.getevent.GetEventResult;

@RestController
public final class GetEventController {
  private final GetEventHandler handler;

  public GetEventController(GetEventHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/events/{id}")
  public GetEventResponse get(Authentication authentication, @PathVariable("id") UUID eventId) {
    boolean privileged = isPrivileged(authentication);
    GetEventResult result = handler.handle(new GetEventQuery(eventId, privileged));
    return new GetEventResponse(
        result.eventId(),
        result.slug(),
        result.title(),
        result.description(),
        result.status(),
        result.version(),
        result.createdAt(),
        result.updatedAt());
  }

  private static boolean isPrivileged(Authentication auth) {
    return auth != null
        && auth.getAuthorities().stream()
            .anyMatch(
                a ->
                    "ROLE_ORGANIZER_ADMIN".equals(a.getAuthority())
                        || "ROLE_INTERNAL_SERVICE".equals(a.getAuthority()));
  }
}
