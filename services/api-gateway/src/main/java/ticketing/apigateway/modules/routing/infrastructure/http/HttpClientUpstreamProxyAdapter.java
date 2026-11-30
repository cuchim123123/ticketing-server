package ticketing.apigateway.modules.routing.infrastructure.http;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import ticketing.apigateway.modules.routing.application.models.UpstreamResponse;
import ticketing.apigateway.modules.routing.application.ports.outbound.UpstreamProxyPort;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

public final class HttpClientUpstreamProxyAdapter implements UpstreamProxyPort {
  private static final Set<String> HOP_BY_HOP_RESPONSE_HEADERS =
      Set.of("connection", "keep-alive", "transfer-encoding", "upgrade", "content-length");
  private static final Set<String> RESTRICTED_REQUEST_HEADERS =
      Set.of("connection", "content-length", "expect", "host", "upgrade", "transfer-encoding");

  private final Map<RouteTarget, String> baseUrls;
  private final Duration timeout;
  private final HttpClient httpClient;

  public HttpClientUpstreamProxyAdapter(Map<RouteTarget, String> baseUrls, Duration timeout) {
    this.baseUrls = new EnumMap<>(RouteTarget.class);
    this.baseUrls.putAll(baseUrls);
    this.timeout = timeout;
    this.httpClient =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
  }

  @Override
  public UpstreamResponse forward(
      RouteTarget target,
      String method,
      String path,
      String rawQuery,
      Map<String, List<String>> headers,
      String body,
      boolean sseStream) {
    String base = baseUrls.get(target);
    if (base == null || base.isBlank()) {
      return badGateway("Upstream route is not configured for " + target.name());
    }
    String fullUrl =
        base.replaceAll("/+$", "")
            + path
            + (rawQuery == null || rawQuery.isBlank() ? "" : "?" + rawQuery);
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(URI.create(fullUrl))
            .timeout(sseStream ? Duration.ofSeconds(30) : timeout);
    for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
      String lower = entry.getKey().toLowerCase(Locale.ROOT);
      if (lower.startsWith(":") || RESTRICTED_REQUEST_HEADERS.contains(lower)) {
        continue;
      }
      for (String val : entry.getValue()) {
        builder.header(entry.getKey(), val);
      }
    }
    HttpRequest.BodyPublisher publisher =
        (body != null && !body.isEmpty())
            ? HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8)
            : HttpRequest.BodyPublishers.noBody();
    builder.method(method.toUpperCase(Locale.ROOT), publisher);

    try {
      HttpResponse<String> response =
          httpClient.send(
              builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      Map<String, List<String>> respHeaders = new LinkedHashMap<>();
      for (Map.Entry<String, List<String>> entry : response.headers().map().entrySet()) {
        String lower = entry.getKey().toLowerCase(Locale.ROOT);
        if (!lower.startsWith(":") && !HOP_BY_HOP_RESPONSE_HEADERS.contains(lower)) {
          respHeaders.put(entry.getKey(), List.copyOf(entry.getValue()));
        }
      }
      return new UpstreamResponse(response.statusCode(), respHeaders, response.body());
    } catch (IOException ex) {
      return badGateway("Upstream service unreachable: " + target.name());
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      return badGateway("Upstream request interrupted: " + target.name());
    }
  }

  private static UpstreamResponse badGateway(String detail) {
    String json =
        "{\"type\":\"about:blank\",\"title\":\"UPSTREAM_UNAVAILABLE\",\"status\":502,\"detail\":\""
            + detail
            + "\",\"code\":\"UPSTREAM_UNAVAILABLE\"}";
    return new UpstreamResponse(
        502, Map.of("Content-Type", List.of("application/problem+json")), json);
  }
}
