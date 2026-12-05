package ticketing.catalog.modules.performance.presentation.http.listeventperformances;

import java.util.Objects;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.queries.listeventperformances.ListEventPerformancesHandler;
import ticketing.catalog.modules.performance.application.queries.listeventperformances.ListEventPerformancesQuery;

@RestController
public final class ListEventPerformancesController {
  private final ListEventPerformancesHandler handler;

  public ListEventPerformancesController(ListEventPerformancesHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/events/{id}/performances")
  public ListEventPerformancesResponse list(
      Authentication authentication, @PathVariable("id") UUID eventId) {
    boolean privileged =
        authentication != null
            && authentication.getAuthorities().stream()
                .anyMatch(
                    a ->
                        "ROLE_ORGANIZER_ADMIN".equals(a.getAuthority())
                            || "ROLE_INTERNAL_SERVICE".equals(a.getAuthority()));
    return new ListEventPerformancesResponse(
        handler.handle(new ListEventPerformancesQuery(eventId, privileged)).performances());
  }
}
