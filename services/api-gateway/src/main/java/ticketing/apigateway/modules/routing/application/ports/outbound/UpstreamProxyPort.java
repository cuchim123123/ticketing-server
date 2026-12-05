package ticketing.apigateway.modules.routing.application.ports.outbound;

import java.util.List;
import java.util.Map;
import ticketing.apigateway.modules.routing.application.models.UpstreamResponse;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

public interface UpstreamProxyPort {
  UpstreamResponse forward(
      RouteTarget target,
      String method,
      String path,
      String rawQuery,
      Map<String, List<String>> headers,
      String rawLatin1Body,
      boolean sseStream);
}
