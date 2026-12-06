package ticketing.apigateway.configuration;

import jakarta.annotation.PreDestroy;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayOutputStream;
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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestCommand;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestHandler;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestResult;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;
import ticketing.apigateway.modules.routing.domain.policies.RoutePolicy;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteDecision;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

public final class EdgeProxyFilter extends OncePerRequestFilter {
  private static final Set<String> HOP_BY_HOP =
      Set.of("connection", "keep-alive", "transfer-encoding", "upgrade", "content-length");
  private static final int MAX_CONCURRENT_SSE = 512;

  private final ProxyRequestHandler handler;
  private final RoutePolicy routePolicy;
  private final TokenVerifierPort tokenVerifier;
  private final String projectionBaseUrl;
  private final Set<String> allowedOrigins;
  private final int maxBodyBytes;
  private final int maxWebhookBodyBytes;
  private final Clock clock;
  private final HttpClient sseClient;
  private final Semaphore ssePermits = new Semaphore(MAX_CONCURRENT_SSE);
  private final ExecutorService sseExecutor =
      new ThreadPoolExecutor(
          4,
          MAX_CONCURRENT_SSE,
          60L,
          TimeUnit.SECONDS,
          new ArrayBlockingQueue<>(MAX_CONCURRENT_SSE),
          Thread.ofVirtual().name("gateway-sse-", 0).factory(),
          new ThreadPoolExecutor.AbortPolicy());

  public EdgeProxyFilter(
      ProxyRequestHandler handler,
      RoutePolicy routePolicy,
      TokenVerifierPort tokenVerifier,
      String projectionBaseUrl,
      List<String> allowedOrigins,
      int maxBodyBytes,
      int maxWebhookBodyBytes,
      Clock clock) {
    this.handler = Objects.requireNonNull(handler, "handler required");
    this.routePolicy = Objects.requireNonNull(routePolicy, "routePolicy required");
    this.tokenVerifier = Objects.requireNonNull(tokenVerifier, "tokenVerifier required");
    this.projectionBaseUrl =
        projectionBaseUrl == null ? "" : projectionBaseUrl.replaceAll("/+$", "");
    this.allowedOrigins = allowedOrigins == null ? Set.of() : Set.copyOf(allowedOrigins);
    this.maxBodyBytes = Math.max(1024, maxBodyBytes);
    this.maxWebhookBodyBytes = Math.max(1024, maxWebhookBodyBytes);
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.sseClient =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
  }

  @PreDestroy
  public void shutdown() {
    sseExecutor.shutdownNow();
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

    String rawPath = request.getRequestURI();
    String canonicalPath = RoutePolicy.canonicalizePath(rawPath);
    RouteDecision preDecision = routePolicy.resolve(request.getMethod(), rawPath);
    if (preDecision.target() == RouteTarget.BLOCKED_INTERNAL) {
      writeProblem(
          response, 403, "FORBIDDEN_EDGE_ROUTE", "Internal or malformed path forbidden at edge");
      return;
    }
    if ("GET".equalsIgnoreCase(request.getMethod()) && preDecision.sseStream()) {
      streamSseAsync(request, response, canonicalPath);
      return;
    }

    int bodyLimit = preDecision.webhookRawPassthrough() ? maxWebhookBodyBytes : maxBodyBytes;
    BoundedBody read = readBoundedBody(request.getInputStream(), bodyLimit);
    if (read.exceeded()) {
      writeProblem(response, 413, "PAYLOAD_TOO_LARGE", "Request body exceeds edge limit");
      return;
    }

    Map<String, List<String>> headers = new LinkedHashMap<>();
    Enumeration<String> names = request.getHeaderNames();
    while (names != null && names.hasMoreElements()) {
      String name = names.nextElement();
      headers.put(name, Collections.list(request.getHeaders(name)));
    }
    ProxyRequestResult result =
        handler.handle(
            new ProxyRequestCommand(
                request.getMethod(),
                rawPath,
                request.getQueryString(),
                request.getRemoteAddr(),
                headers,
                new String(read.bytes(), StandardCharsets.ISO_8859_1),
                read.bytes().length));
    response.setStatus(result.statusCode());
    for (Map.Entry<String, List<String>> entry : result.headers().entrySet()) {
      for (String value : entry.getValue()) {
        response.addHeader(entry.getKey(), value);
      }
    }
    byte[] outBytes = result.rawLatin1Body().getBytes(StandardCharsets.ISO_8859_1);
    if (outBytes.length > 0) {
      response.getOutputStream().write(outBytes);
      response.getOutputStream().flush();
    }
  }

  private void streamSseAsync(
      HttpServletRequest request, HttpServletResponse response, String canonicalPath)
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
    List<String> authHeaders = Collections.list(request.getHeaders("Authorization"));
    if (authHeaders.size() != 1) {
      writeProblem(response, 401, "UNAUTHORIZED", "Single Bearer Authorization header required");
      return;
    }
    String auth = authHeaders.getFirst();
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
    if (!ssePermits.tryAcquire()) {
      response.setHeader("Retry-After", "2");
      writeProblem(response, 503, "SSE_CAPACITY_EXCEEDED", "Too many concurrent SSE streams");
      return;
    }

    String targetPath = canonicalPath;
    if (canonicalPath.startsWith("/sse/v1/bookings/")) {
      String bookingId = canonicalPath.substring("/sse/v1/bookings/".length());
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

    if (request.isAsyncSupported()) {
      AsyncContext async = request.startAsync(request, response);
      async.setTimeout(0L);
      AtomicBoolean asyncFinished = new AtomicBoolean(false);
      async.addListener(
          new AsyncListener() {
            @Override
            public void onComplete(AsyncEvent event) {
              asyncFinished.set(true);
            }

            @Override
            public void onTimeout(AsyncEvent event) {
              asyncFinished.set(true);
            }

            @Override
            public void onError(AsyncEvent event) {
              asyncFinished.set(true);
            }

            @Override
            public void onStartAsync(AsyncEvent event) {
              // No-op
            }
          });
      sseExecutor.execute(
          () -> {
            try {
              pumpSse(reqBuilder.build(), (HttpServletResponse) async.getResponse());
            } finally {
              ssePermits.release();
              if (asyncFinished.compareAndSet(false, true)) {
                try {
                  async.complete();
                } catch (IllegalStateException ignored) {
                  // Container already completed AsyncContext on client disconnect/error.
                  return;
                }
              }
            }
          });
      return;
    }

    try {
      pumpSse(reqBuilder.build(), response);
    } finally {
      ssePermits.release();
    }
  }

  private void pumpSse(HttpRequest upstreamReq, HttpServletResponse response) {
    try {
      HttpResponse<InputStream> upstream =
          sseClient.send(upstreamReq, HttpResponse.BodyHandlers.ofInputStream());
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
      safeWriteProblem(response, 502, "UPSTREAM_UNAVAILABLE", "SSE stream interrupted");
    } catch (IOException ex) {
      safeWriteProblem(
          response, 502, "UPSTREAM_UNAVAILABLE", "Projection SSE upstream unreachable");
    }
  }

  private static BoundedBody readBoundedBody(InputStream in, int maxBytes) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, 4096));
    byte[] buf = new byte[4096];
    int total = 0;
    int read;
    while ((read = in.read(buf)) != -1) {
      total += read;
      if (total > maxBytes) {
        return new BoundedBody(new byte[0], true);
      }
      out.write(buf, 0, read);
    }
    return new BoundedBody(out.toByteArray(), false);
  }

  private record BoundedBody(byte[] bytes, boolean exceeded) {}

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

  private static void safeWriteProblem(
      HttpServletResponse response, int status, String code, String detail) {
    if (response.isCommitted()) {
      return;
    }
    try {
      writeProblem(response, status, code, detail);
    } catch (IOException ignored) {
      // Client already disconnected.
      return;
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
