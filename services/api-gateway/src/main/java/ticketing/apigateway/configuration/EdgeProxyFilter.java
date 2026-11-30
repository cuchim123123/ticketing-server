package ticketing.apigateway.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestCommand;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestHandler;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestResult;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;

public final class EdgeProxyFilter extends OncePerRequestFilter {
  private static final Set<String> HOP_BY_HOP =
      Set.of("connection", "keep-alive", "transfer-encoding", "upgrade", "content-length");

  private final ProxyRequestHandler handler;
  private final TokenVerifierPort tokenVerifier;
  private final String projectionBaseUrl;
  private final Set<String> allowedOrigins;
  private final Clock clock;
  private final HttpClient sseClient;

  public EdgeProxyFilter(
      ProxyRequestHandler handler,
      TokenVerifierPort tokenVerifier,
      String projectionBaseUrl,
      List<String> allowedOrigins,
      Clock clock) {
    this.handler = Objects.requireNonNull(handler, "handler required");
    this.tokenVerifier = Objects.requireNonNull(tokenVerifier, "tokenVerifier required");
    this.projectionBaseUrl =
        projectionBaseUrl == null ? "" : projectionBaseUrl.replaceAll("/+$", "");
    this.allowedOrigins = allowedOrigins == null ? Set.of() : Set.copyOf(allowedOrigins);
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.sseClient =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest request) {
    String path = request.getRequestURI();
    return path == null
        || (!path.equals("/.well-known/jwks.json")
            && !path.startsWith("/api/v1/")
            && !path.startsWith("/sse/v1/"));
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    applyCorsHeaders(request, response);
    if ("OPTIONS".equalsIgnoreCase(request.getMethod())) {
      response.setStatus(HttpServletResponse.SC_NO_CONTENT);
      return;
    }

    String path = request.getRequestURI();
    if ("GET".equalsIgnoreCase(request.getMethod())
        && ((path.startsWith("/api/v1/bookings/") && path.endsWith("/stream"))
            || path.startsWith("/sse/v1/bookings/"))) {
      streamSse(request, response, path);
      return;
    }

    Map<String, List<String>> headers = new LinkedHashMap<>();
    Enumeration<String> names = request.getHeaderNames();
    while (names != null && names.hasMoreElements()) {
      String name = names.nextElement();
      headers.put(name, Collections.list(request.getHeaders(name)));
    }
    byte[] rawBytes = request.getInputStream().readAllBytes();
    String body = new String(rawBytes, StandardCharsets.UTF_8);
    ProxyRequestResult result =
        handler.handle(
            new ProxyRequestCommand(
                request.getMethod(),
                path,
                request.getQueryString(),
                request.getRemoteAddr(),
                headers,
                body,
                rawBytes.length));
    response.setStatus(result.statusCode());
    for (Map.Entry<String, List<String>> entry : result.headers().entrySet()) {
      for (String value : entry.getValue()) {
        response.addHeader(entry.getKey(), value);
      }
    }
    byte[] outBytes = result.body().getBytes(StandardCharsets.UTF_8);
    if (outBytes.length > 0) {
      response.getOutputStream().write(outBytes);
      response.getOutputStream().flush();
    }
  }

  private void streamSse(HttpServletRequest request, HttpServletResponse response, String path)
      throws IOException {
    String query = request.getQueryString();
    if (query != null && query.toLowerCase(Locale.ROOT).contains("token=")) {
      writeProblem(
          response,
          400,
          "QUERY_TOKEN_FORBIDDEN",
          "SSE authentication must use Authorization: Bearer header (SEC-004)");
      return;
    }
    String auth = request.getHeader("Authorization");
    if (auth == null || !auth.startsWith("Bearer ")) {
      writeProblem(response, 401, "UNAUTHORIZED", "Bearer token required for SSE stream");
      return;
    }
    if (tokenVerifier.verify(auth.substring(7).trim(), clock.instant()).isEmpty()) {
      writeProblem(response, 401, "UNAUTHORIZED", "Invalid or expired bearer token");
      return;
    }
    if (projectionBaseUrl.isBlank()) {
      writeProblem(response, 502, "UPSTREAM_UNAVAILABLE", "Projection upstream is not configured");
      return;
    }

    String targetPath = path;
    if (path.startsWith("/sse/v1/bookings/")) {
      String bookingId = path.substring("/sse/v1/bookings/".length());
      targetPath = "/api/v1/bookings/" + bookingId + "/stream";
    }
    String fullUrl =
        projectionBaseUrl + targetPath + (query == null || query.isBlank() ? "" : "?" + query);

    HttpRequest.Builder reqBuilder =
        HttpRequest.newBuilder(URI.create(fullUrl))
            .GET()
            .header("Authorization", auth)
            .header("Accept", "text/event-stream");
    String lastEventId = request.getHeader("Last-Event-ID");
    if (lastEventId != null && !lastEventId.isBlank()) {
      reqBuilder.header("Last-Event-ID", lastEventId);
    }

    try {
      HttpResponse<InputStream> upstream =
          sseClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofInputStream());
      response.setStatus(upstream.statusCode());
      for (Map.Entry<String, List<String>> entry : upstream.headers().map().entrySet()) {
        String lower = entry.getKey().toLowerCase(Locale.ROOT);
        if (!lower.startsWith(":") && !HOP_BY_HOP.contains(lower)) {
          for (String val : entry.getValue()) {
            response.addHeader(entry.getKey(), val);
          }
        }
      }
      response.setHeader("Cache-Control", "no-store");
      response.setHeader("X-Accel-Buffering", "no");
      response.setHeader("X-Content-Type-Options", "nosniff");
      response.flushBuffer();

      try (InputStream in = upstream.body()) {
        byte[] buf = new byte[1024];
        int read;
        while ((read = in.read(buf)) != -1) {
          response.getOutputStream().write(buf, 0, read);
          response.getOutputStream().flush();
        }
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      writeProblem(response, 502, "UPSTREAM_UNAVAILABLE", "SSE stream interrupted");
    } catch (IOException ex) {
      if (!response.isCommitted()) {
        writeProblem(response, 502, "UPSTREAM_UNAVAILABLE", "Projection SSE upstream unreachable");
      }
    }
  }

  private void applyCorsHeaders(HttpServletRequest request, HttpServletResponse response) {
    String origin = request.getHeader("Origin");
    if (origin != null && allowedOrigins.contains(origin)) {
      response.setHeader("Access-Control-Allow-Origin", origin);
      response.setHeader("Vary", "Origin");
      response.setHeader("Access-Control-Allow-Credentials", "true");
      response.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
      response.setHeader(
          "Access-Control-Allow-Headers",
          "Authorization, Content-Type, Idempotency-Key, Last-Event-ID, X-Correlation-Id");
    }
  }

  private static void writeProblem(
      HttpServletResponse response, int status, String code, String detail) throws IOException {
    String json =
        "{\"type\":\"about:blank\",\"title\":\""
            + code
            + "\",\"status\":"
            + status
            + ",\"detail\":\""
            + detail
            + "\",\"code\":\""
            + code
            + "\"}";
    response.setStatus(status);
    response.setContentType("application/problem+json");
    response.setHeader("Cache-Control", "no-store");
    response.getOutputStream().write(json.getBytes(StandardCharsets.UTF_8));
    response.getOutputStream().flush();
  }
}
