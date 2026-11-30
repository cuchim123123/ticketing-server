package ticketing.payment.modules.payment.presentation.http.requestrefund;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundCommand;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundResult;

@RestController
public final class RequestRefundController {
  private final RequestRefundHandler handler;

  public RequestRefundController(RequestRefundHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/refunds")
  public ResponseEntity<RequestRefundResponse> requestRefund(
      @PathVariable UUID bookingId, @Valid @RequestBody RequestRefundRequest request) {
    RequestRefundResult res =
        handler.handle(
            new RequestRefundCommand(
                bookingId,
                request.amountMinorUnits(),
                request.currency(),
                request.idempotencyKey(),
                request.reason()));
    return ResponseEntity.ok(
        new RequestRefundResponse(
            res.refundId(),
            res.bookingId(),
            res.providerCode(),
            res.amountMinorUnits(),
            res.currency(),
            res.status(),
            res.providerRefundReference(),
            res.idempotentReplay(),
            res.updatedAt()));
  }
}
