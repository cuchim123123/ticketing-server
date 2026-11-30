package ticketing.payment.modules.payment.presentation.http.closeinitiationgate;

import java.util.Objects;
import java.util.UUID;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateCommand;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateResult;

@RestController
public final class CloseInitiationGateController {
  private final CloseInitiationGateHandler handler;

  public CloseInitiationGateController(CloseInitiationGateHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/payment-sessions/{bookingId}/close-initiation-gate")
  public CloseInitiationGateResponse close(
      @PathVariable("bookingId") UUID bookingId,
      @RequestBody(required = false) CloseInitiationGateRequest req) {
    CloseInitiationGateResult result =
        handler.handle(
            new CloseInitiationGateCommand(bookingId, req == null ? null : req.reason()));
    return new CloseInitiationGateResponse(
        result.bookingId(),
        result.sessionExisted(),
        result.safeForUnpaidRelease(),
        result.closedReason(),
        result.closedAt());
  }
}
