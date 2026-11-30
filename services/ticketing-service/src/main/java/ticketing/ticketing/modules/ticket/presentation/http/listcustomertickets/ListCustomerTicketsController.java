package ticketing.ticketing.modules.ticket.presentation.http.listcustomertickets;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.queries.listcustomertickets.ListCustomerTicketsHandler;
import ticketing.ticketing.modules.ticket.application.queries.listcustomertickets.ListCustomerTicketsQuery;

@RestController
public final class ListCustomerTicketsController {
  private final ListCustomerTicketsHandler handler;

  public ListCustomerTicketsController(ListCustomerTicketsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/tickets")
  public ResponseEntity<ListCustomerTicketsResponse> listMine(Principal principal) {
    var res = handler.handle(new ListCustomerTicketsQuery(UUID.fromString(principal.getName())));
    return ResponseEntity.ok(new ListCustomerTicketsResponse(res.tickets()));
  }
}
