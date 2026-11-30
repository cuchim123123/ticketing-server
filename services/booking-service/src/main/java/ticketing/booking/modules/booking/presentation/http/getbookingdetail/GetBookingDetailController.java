package ticketing.booking.modules.booking.presentation.http.getbookingdetail;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.queries.getbookingdetail.GetBookingDetailHandler;
import ticketing.booking.modules.booking.application.queries.getbookingdetail.GetBookingDetailQuery;

@RestController
public final class GetBookingDetailController {
  private final GetBookingDetailHandler handler;

  public GetBookingDetailController(GetBookingDetailHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/bookings/{bookingId}")
  public ResponseEntity<GetBookingDetailResponse> getBooking(
      @PathVariable UUID bookingId, Principal principal) {
    var res =
        handler.handle(
            new GetBookingDetailQuery(bookingId, UUID.fromString(principal.getName()), false));
    return ResponseEntity.ok(new GetBookingDetailResponse(res.detail()));
  }
}
