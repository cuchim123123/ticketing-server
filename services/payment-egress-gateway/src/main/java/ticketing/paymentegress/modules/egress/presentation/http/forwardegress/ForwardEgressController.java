package ticketing.paymentegress.modules.egress.presentation.http.forwardegress;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.paymentegress.modules.egress.application.commands.forwardegress.ForwardEgressCommand;
import ticketing.paymentegress.modules.egress.application.commands.forwardegress.ForwardEgressHandler;
import ticketing.paymentegress.modules.egress.application.commands.forwardegress.ForwardEgressResult;

@RestController
public final class ForwardEgressController {
  private final ForwardEgressHandler handler;

  public ForwardEgressController(ForwardEgressHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/egress/forward")
  public ResponseEntity<ForwardEgressResponse> forward(
      @Valid @RequestBody ForwardEgressRequest request) {
    ForwardEgressResult result =
        handler.handle(
            new ForwardEgressCommand(
                request.providerCode(),
                request.method(),
                request.targetUrl(),
                request.headers(),
                request.body(),
                request.timeoutMs()));
    return ResponseEntity.ok(
        new ForwardEgressResponse(result.statusCode(), result.headers(), result.body()));
  }
}
