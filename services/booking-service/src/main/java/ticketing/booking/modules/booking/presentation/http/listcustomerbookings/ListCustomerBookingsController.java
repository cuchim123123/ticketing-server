package ticketing.booking.modules.booking.presentation.http.listcustomerbookings;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.queries.listcustomerbookings.ListCustomerBookingsHandler;
import ticketing.booking.modules.booking.application.queries.listcustomerbookings.ListCustomerBookingsQuery;

@RestController
public final class ListCustomerBookingsController {
  private final ListCustomerBookingsHandler handler;

  public ListCustomerBookingsController(ListCustomerBookingsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/bookings")
  public ResponseEntity<ListCustomerBookingsResponse> listMine(Principal principal) {
    var res = handler.handle(new ListCustomerBookingsQuery(UUID.fromString(principal.getName())));
    return ResponseEntity.ok(new ListCustomerBookingsResponse(res.bookings()));
  }
}
