package ticketing.apigateway.modules.routing.application.models;

import java.util.List;
import java.util.Map;

/** Upstream response with raw payload bytes encoded losslessly as ISO-8859-1 (1:1 bytes). */
public record UpstreamResponse(
    int statusCode, Map<String, List<String>> headers, String rawLatin1Body) {
  public UpstreamResponse {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    rawLatin1Body = rawLatin1Body == null ? "" : rawLatin1Body;
  }
}
