package ticketing.payment.modules.payment.application.commands.receiveproviderwebhook;

import java.util.Map;

public record ReceiveProviderWebhookCommand(
    String providerCode, String rawBody, Map<String, String> headers) {
  public ReceiveProviderWebhookCommand {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
  }
}
