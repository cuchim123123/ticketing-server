package ticketing.booking.modules.booking.presentation.http.handleentitlementresult;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultCommand;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultHandler;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultResult;

@RestController
public final class HandleEntitlementResultController {
  private final HandleEntitlementResultHandler handler;

  public HandleEntitlementResultController(HandleEntitlementResultHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/entitlement-result")
  public ResponseEntity<HandleEntitlementResultResponse> handleResult(
      @PathVariable UUID bookingId, @Valid @RequestBody HandleEntitlementResultRequest request) {
    HandleEntitlementResultResult res =
        handler.handle(
            new HandleEntitlementResultCommand(
                bookingId,
                request.messageId(),
                request.operationId(),
                request.resultType(),
                request.availableVerifiedAt(),
                request.reason()));
    return ResponseEntity.ok(
        new HandleEntitlementResultResponse(
            res.bookingId(),
            res.bookingStatus(),
            res.paymentStatus(),
            res.fulfillmentStatus(),
            res.duplicateDelivery(),
            res.updatedAt()));
  }
}
