package ticketing.paymentegress.modules.egress.application.commands.forwardegress;

import java.util.Map;

public record ForwardEgressCommand(
    String providerCode,
    String method,
    String targetUrl,
    Map<String, String> headers,
    String body,
    Integer timeoutMs) {
  public ForwardEgressCommand {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
  }
}
