package ticketing.paymentegress.modules.egress.presentation.http.forwardegress;

import java.util.Map;

public record ForwardEgressResponse(int statusCode, Map<String, String> headers, String body) {
  public ForwardEgressResponse {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    body = body == null ? "" : body;
  }
}
