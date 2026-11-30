package ticketing.booking.modules.booking.presentation.http.applypaymentoutcome;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeCommand;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeHandler;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeResult;

@RestController
public final class ApplyPaymentOutcomeController {
  private final ApplyPaymentOutcomeHandler handler;

  public ApplyPaymentOutcomeController(ApplyPaymentOutcomeHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/payment-outcome")
  public ResponseEntity<ApplyPaymentOutcomeResponse> apply(
      @PathVariable UUID bookingId, @Valid @RequestBody ApplyPaymentOutcomeRequest request) {
    ApplyPaymentOutcomeResult res =
        handler.handle(
            new ApplyPaymentOutcomeCommand(
                bookingId,
                request.messageId(),
                request.operationId(),
                request.outcomeType(),
                request.releaseAuthorizationId(),
                request.detail()));
    return ResponseEntity.ok(
        new ApplyPaymentOutcomeResponse(
            res.bookingId(),
            res.bookingStatus(),
            res.paymentStatus(),
            res.fulfillmentStatus(),
            res.duplicateDelivery(),
            res.honoredPriorWithdrawalIntent(),
            res.updatedAt()));
  }
}
