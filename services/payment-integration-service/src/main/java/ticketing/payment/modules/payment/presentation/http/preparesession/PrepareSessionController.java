package ticketing.payment.modules.payment.presentation.http.preparesession;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionCommand;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionHandler;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionResult;

@RestController
public final class PrepareSessionController {
  private final PrepareSessionHandler handler;

  public PrepareSessionController(PrepareSessionHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/payment-sessions")
  public ResponseEntity<PrepareSessionResponse> prepare(
      @Valid @RequestBody PrepareSessionRequest request) {
    PrepareSessionResult res =
        handler.handle(
            new PrepareSessionCommand(
                request.bookingId(),
                request.performanceId(),
                request.customerId(),
                request.amountMinorUnits(),
                request.currency(),
                request.checkoutDeadline()));
    return ResponseEntity.status(res.alreadyExisted() ? HttpStatus.OK : HttpStatus.CREATED)
        .body(
            new PrepareSessionResponse(
                res.paymentSessionId(),
                res.bookingId(),
                res.initiationGateStatus(),
                res.collectionStatus(),
                res.alreadyExisted(),
                res.createdAt()));
  }
}
