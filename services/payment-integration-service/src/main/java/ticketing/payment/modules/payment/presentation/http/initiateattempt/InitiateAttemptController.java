package ticketing.payment.modules.payment.presentation.http.initiateattempt;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptCommand;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptHandler;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptResult;

@RestController
public final class InitiateAttemptController {
  private final InitiateAttemptHandler handler;

  public InitiateAttemptController(InitiateAttemptHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/bookings/{bookingId}/payment-attempts")
  public ResponseEntity<InitiateAttemptResponse> initiate(
      @PathVariable UUID bookingId, @RequestBody(required = false) InitiateAttemptRequest request) {
    InitiateAttemptResult res =
        handler.handle(
            new InitiateAttemptCommand(
                bookingId,
                request == null ? null : request.preferredProviderCode(),
                request == null ? null : request.idempotencyKey(),
                request == null ? null : request.returnUrl(),
                request != null && request.confirmImmediately()));
    return ResponseEntity.status(HttpStatus.CREATED)
        .body(
            new InitiateAttemptResponse(
                res.paymentSessionId(),
                res.attemptId(),
                res.providerCode(),
                res.providerReference(),
                res.attemptStatus(),
                res.collectionStatus(),
                res.quarantined(),
                res.redirectUrl()));
  }
}
