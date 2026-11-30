package ticketing.apigateway.modules.routing.application.models;

import java.util.List;
import java.util.Map;

public record UpstreamResponse(int statusCode, Map<String, List<String>> headers, String body) {
  public UpstreamResponse {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    body = body == null ? "" : body;
  }
}
