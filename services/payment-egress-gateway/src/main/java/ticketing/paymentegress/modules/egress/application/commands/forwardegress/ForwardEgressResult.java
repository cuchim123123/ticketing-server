package ticketing.paymentegress.modules.egress.application.commands.forwardegress;

import java.util.Map;

public record ForwardEgressResult(int statusCode, Map<String, String> headers, String body) {
  public ForwardEgressResult {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    body = body == null ? "" : body;
  }
}
