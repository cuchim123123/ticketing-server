package ticketing.apigateway.modules.routing.application.commands.proxyrequest;

import java.util.List;
import java.util.Map;

public record ProxyRequestResult(
    int statusCode, Map<String, List<String>> headers, String body, boolean sseStream) {
  public ProxyRequestResult {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    body = body == null ? "" : body;
  }
}
