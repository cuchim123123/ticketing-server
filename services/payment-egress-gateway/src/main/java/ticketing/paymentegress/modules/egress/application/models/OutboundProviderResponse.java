package ticketing.paymentegress.modules.egress.application.models;

import java.util.Map;

public record OutboundProviderResponse(int statusCode, Map<String, String> headers, String body) {
  public OutboundProviderResponse {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    body = body == null ? "" : body;
  }
}
