package ticketing.payment.modules.payment.presentation.http.reconcileattempt;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptCommand;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptHandler;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptResult;

@RestController
public final class ReconcileAttemptController {
  private final ReconcileAttemptHandler handler;

  public ReconcileAttemptController(ReconcileAttemptHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/reconcile")
  public ResponseEntity<ReconcileAttemptResponse> reconcile(
      @PathVariable UUID bookingId,
      @RequestBody(required = false) ReconcileAttemptRequest request) {
    ReconcileAttemptResult res =
        handler.handle(
            new ReconcileAttemptCommand(
                bookingId,
                request == null ? null : request.attemptId(),
                request != null && request.attemptCancel()));
    return ResponseEntity.ok(
        new ReconcileAttemptResponse(
            res.paymentSessionId(),
            res.attemptId(),
            res.providerCode(),
            res.attemptStatus(),
            res.collectionStatus(),
            res.safeForUnpaidRelease(),
            res.quarantined()));
  }
}
