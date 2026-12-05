package ticketing.catalog.modules.event.presentation.http.listevents;

import java.util.Objects;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.event.application.queries.listevents.ListEventsHandler;
import ticketing.catalog.modules.event.application.queries.listevents.ListEventsQuery;

@RestController
public final class ListEventsController {
  private final ListEventsHandler handler;

  public ListEventsController(ListEventsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/events")
  public ListEventsResponse list(
      Authentication authentication,
      @RequestParam(name = "status", required = false) String statusFilter) {
    boolean privileged =
        authentication != null
            && authentication.getAuthorities().stream()
                .anyMatch(
                    a ->
                        "ROLE_ORGANIZER_ADMIN".equals(a.getAuthority())
                            || "ROLE_INTERNAL_SERVICE".equals(a.getAuthority()));
    return new ListEventsResponse(
        handler.handle(new ListEventsQuery(statusFilter, privileged)).events());
  }
}
