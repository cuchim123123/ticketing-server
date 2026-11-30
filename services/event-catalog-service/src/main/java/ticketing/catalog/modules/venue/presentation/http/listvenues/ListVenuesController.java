package ticketing.catalog.modules.venue.presentation.http.listvenues;

import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.venue.application.queries.listvenues.ListVenuesHandler;
import ticketing.catalog.modules.venue.application.queries.listvenues.ListVenuesQuery;
import ticketing.catalog.modules.venue.application.queries.listvenues.ListVenuesResult;

@RestController
public final class ListVenuesController {
  private final ListVenuesHandler handler;

  public ListVenuesController(ListVenuesHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @GetMapping("/api/v1/venues")
  public ResponseEntity<ListVenuesResponse> list() {
    ListVenuesResult result = handler.handle(new ListVenuesQuery());
    return ResponseEntity.ok(new ListVenuesResponse(result.venues()));
  }
}
