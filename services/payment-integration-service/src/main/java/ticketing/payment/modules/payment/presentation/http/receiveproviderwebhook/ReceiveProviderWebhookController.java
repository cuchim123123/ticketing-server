package ticketing.payment.modules.payment.presentation.http.receiveproviderwebhook;

import java.util.Map;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.commands.receiveproviderwebhook.ReceiveProviderWebhookCommand;
import ticketing.payment.modules.payment.application.commands.receiveproviderwebhook.ReceiveProviderWebhookHandler;
import ticketing.payment.modules.payment.application.commands.receiveproviderwebhook.ReceiveProviderWebhookResult;

@RestController
public final class ReceiveProviderWebhookController {
  private final ReceiveProviderWebhookHandler handler;

  public ReceiveProviderWebhookController(ReceiveProviderWebhookHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/webhooks/payments/{providerCode}")
  public ResponseEntity<ReceiveProviderWebhookResponse> receive(
      @PathVariable("providerCode") String providerCode,
      @RequestBody(required = false) ReceiveProviderWebhookRequest req,
      @RequestHeader Map<String, String> headers) {
    String rawBody = req == null || req.rawPayload() == null ? "" : req.rawPayload();
    ReceiveProviderWebhookResult result =
        handler.handle(new ReceiveProviderWebhookCommand(providerCode, rawBody, headers));
    return ResponseEntity.accepted()
        .body(
            new ReceiveProviderWebhookResponse(
                result.providerCode(),
                result.providerEventId(),
                result.duplicate(),
                result.quarantined()));
  }
}
