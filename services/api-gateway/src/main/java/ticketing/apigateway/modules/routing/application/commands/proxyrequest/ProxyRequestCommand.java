package ticketing.apigateway.modules.routing.application.commands.proxyrequest;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public record ProxyRequestCommand(
    String method,
    String path,
    String rawQuery,
    String clientIp,
    Map<String, List<String>> headers,
    String body,
    int bodyByteLength) {
  public ProxyRequestCommand {
    Objects.requireNonNull(method, "method required");
    Objects.requireNonNull(path, "path required");
    clientIp = (clientIp == null || clientIp.isBlank()) ? "unknown" : clientIp;
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    body = body == null ? "" : body;
  }
}
