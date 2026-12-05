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
import java.util.concurrent.Semaphore;
import ticketing.apigateway.modules.routing.application.models.UpstreamResponse;
import ticketing.apigateway.modules.routing.application.ports.outbound.UpstreamProxyPort;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

/**
 * Raw byte-preserving HTTP upstream proxy with per-traffic-class bulkhead isolation and deadlines
 * so hot-path saturation or slow upstreams never starve independent bounded contexts.
 */
public final class HttpClientUpstreamProxyAdapter implements UpstreamProxyPort {
  private static final Set<String> HOP_BY_HOP_RESPONSE_HEADERS =
      Set.of("connection", "keep-alive", "transfer-encoding", "upgrade", "content-length");
  private static final Set<String> RESTRICTED_REQUEST_HEADERS =
      Set.of("connection", "content-length", "expect", "host", "upgrade", "transfer-encoding");

  private final Map<RouteTarget, String> baseUrls;
  private final Map<RouteTarget, Semaphore> bulkheads;
  private final Duration defaultTimeout;
  private final HttpClient httpClient;

  public HttpClientUpstreamProxyAdapter(Map<RouteTarget, String> baseUrls, Duration timeout) {
    this.baseUrls = new EnumMap<>(RouteTarget.class);
    this.baseUrls.putAll(baseUrls);
    this.defaultTimeout = timeout;
    this.bulkheads = new EnumMap<>(RouteTarget.class);
    for (RouteTarget t : RouteTarget.values()) {
      int permits =
          switch (t) {
            case INVENTORY, ADMISSION, PROJECTION -> 256;
            default -> 128;
          };
      this.bulkheads.put(t, new Semaphore(permits));
    }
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
      String rawLatin1Body,
      boolean sseStream) {
    String base = baseUrls.get(target);
    if (base == null || base.isBlank()) {
      return badGateway("Upstream route is not configured for " + target.name());
    }
    Semaphore bulkhead = bulkheads.get(target);
    if (bulkhead != null && !bulkhead.tryAcquire()) {
      return overloaded("Upstream traffic-class bulkhead saturated for " + target.name());
    }
    try {
      String fullUrl =
          base.replaceAll("/+$", "")
              + path
              + (rawQuery == null || rawQuery.isBlank() ? "" : "?" + rawQuery);
      Duration classTimeout = timeoutFor(target, sseStream);
      HttpRequest.Builder builder =
          HttpRequest.newBuilder(URI.create(fullUrl)).timeout(classTimeout);
      for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
        String lower = entry.getKey().toLowerCase(Locale.ROOT);
        if (lower.startsWith(":") || RESTRICTED_REQUEST_HEADERS.contains(lower)) {
          continue;
        }
        for (String val : entry.getValue()) {
          builder.header(entry.getKey(), val);
        }
      }
      byte[] rawBytes =
          (rawLatin1Body != null && !rawLatin1Body.isEmpty())
              ? rawLatin1Body.getBytes(StandardCharsets.ISO_8859_1)
              : new byte[0];
      HttpRequest.BodyPublisher publisher =
          rawBytes.length > 0
              ? HttpRequest.BodyPublishers.ofByteArray(rawBytes)
              : HttpRequest.BodyPublishers.noBody();
      builder.method(method.toUpperCase(Locale.ROOT), publisher);

      HttpResponse<byte[]> response =
          httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
      Map<String, List<String>> respHeaders = new LinkedHashMap<>();
      for (Map.Entry<String, List<String>> entry : response.headers().map().entrySet()) {
        String lower = entry.getKey().toLowerCase(Locale.ROOT);
        if (!lower.startsWith(":") && !HOP_BY_HOP_RESPONSE_HEADERS.contains(lower)) {
          respHeaders.put(entry.getKey(), List.copyOf(entry.getValue()));
        }
      }
      return new UpstreamResponse(
          response.statusCode(),
          respHeaders,
          new String(response.body(), StandardCharsets.ISO_8859_1));
    } catch (IOException ex) {
      return badGateway("Upstream service unreachable: " + target.name());
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      return badGateway("Upstream request interrupted: " + target.name());
    } finally {
      if (bulkhead != null) {
        bulkhead.release();
      }
    }
  }

  private Duration timeoutFor(RouteTarget target, boolean sseStream) {
    if (sseStream) {
      return Duration.ofSeconds(30);
    }
    Duration cap =
        switch (target) {
          case INVENTORY -> Duration.ofSeconds(3);
          case ADMISSION, PROJECTION -> Duration.ofSeconds(4);
          default -> defaultTimeout;
        };
    return cap.compareTo(defaultTimeout) < 0 ? cap : defaultTimeout;
  }

  private static UpstreamResponse badGateway(String detail) {
    String json =
        "{\"type\":\"about:blank\",\"title\":\"UPSTREAM_UNAVAILABLE\",\"status\":502,\"detail\":\""
            + detail
            + "\",\"code\":\"UPSTREAM_UNAVAILABLE\"}";
    return new UpstreamResponse(
        502, Map.of("Content-Type", List.of("application/problem+json")), json);
  }

  private static UpstreamResponse overloaded(String detail) {
    String json =
        "{\"type\":\"about:blank\",\"title\":\"EDGE_BULKHEAD_SATURATED\",\"status\":503,\"detail\":\""
            + detail
            + "\",\"code\":\"EDGE_BULKHEAD_SATURATED\"}";
    return new UpstreamResponse(
        503,
        Map.of(
            "Content-Type", List.of("application/problem+json"),
            "Retry-After", List.of("1")),
        json);
  }
}
