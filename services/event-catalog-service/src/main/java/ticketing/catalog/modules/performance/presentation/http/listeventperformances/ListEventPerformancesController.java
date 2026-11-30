package ticketing.catalog.modules.performance.presentation.http.listeventperformances;

import java.util.Objects;
import java.util.UUID;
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
  public ListEventPerformancesResponse list(@PathVariable("id") UUID eventId) {
    return new ListEventPerformancesResponse(
        handler.handle(new ListEventPerformancesQuery(eventId)).performances());
  }
}
