package ticketing.apigateway.modules.routing.application.commands.proxyrequest;

import java.util.List;
import java.util.Map;

/** Result carrying raw upstream response payload encoded losslessly as ISO-8859-1 (1:1 bytes). */
public record ProxyRequestResult(
    int statusCode, Map<String, List<String>> headers, String rawLatin1Body, boolean sseStream) {
  public ProxyRequestResult {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    rawLatin1Body = rawLatin1Body == null ? "" : rawLatin1Body;
  }
}
