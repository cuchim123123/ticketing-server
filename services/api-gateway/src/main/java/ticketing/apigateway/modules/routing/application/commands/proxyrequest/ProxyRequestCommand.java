package ticketing.apigateway.modules.routing.application.commands.proxyrequest;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Command carrying raw payload encoded losslessly as ISO-8859-1 code points (1:1 raw bytes). */
public record ProxyRequestCommand(
    String method,
    String path,
    String rawQuery,
    String clientIp,
    Map<String, List<String>> headers,
    String rawLatin1Body,
    int bodyByteLength) {
  public ProxyRequestCommand {
    Objects.requireNonNull(method, "method required");
    Objects.requireNonNull(path, "path required");
    clientIp = (clientIp == null || clientIp.isBlank()) ? "unknown" : clientIp;
    headers = headers == null ? Map.of() : Map.copyOf(headers);
    rawLatin1Body = rawLatin1Body == null ? "" : rawLatin1Body;
  }
}
