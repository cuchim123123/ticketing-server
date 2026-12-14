package ticketing.apigateway.modules.routing.application.commands.proxyrequest;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import ticketing.apigateway.modules.routing.application.models.UpstreamResponse;
import ticketing.apigateway.modules.routing.application.models.VerifiedActor;
import ticketing.apigateway.modules.routing.application.ports.outbound.IdentityRevocationPort;
import ticketing.apigateway.modules.routing.application.ports.outbound.RateLimiterPort;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;
import ticketing.apigateway.modules.routing.application.ports.outbound.UpstreamProxyPort;
import ticketing.apigateway.modules.routing.domain.policies.RoutePolicy;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteDecision;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;

public final class ProxyRequestHandler {
  private static final Set<String> STRIPPED_REQUEST_HEADERS =
      Set.of(
          "host",
          "content-length",
          "connection",
          "keep-alive",
          "transfer-encoding",
          "upgrade",
          "x-user-id",
          "x-user-roles",
          "x-user-groups",
          "x-forwarded-user",
          "x-internal-actor",
          "x-verified-subject",
          "x-inventory-forward-hop");

  private final RoutePolicy routePolicy;
  private final RateLimiterPort rateLimiter;
  private final TokenVerifierPort tokenVerifier;
  private final UpstreamProxyPort upstreamProxy;
  private final IdentityRevocationPort revocationPort;
  private final int maxBodyBytes;
  private final int maxWebhookBodyBytes;
  private final Clock clock;

  public ProxyRequestHandler(
      RoutePolicy routePolicy,
      RateLimiterPort rateLimiter,
      TokenVerifierPort tokenVerifier,
      UpstreamProxyPort upstreamProxy,
      int maxBodyBytes,
      int maxWebhookBodyBytes,
      Clock clock) {
    this(
        routePolicy,
        rateLimiter,
        tokenVerifier,
        upstreamProxy,
        IdentityRevocationPort.NOOP,
        maxBodyBytes,
        maxWebhookBodyBytes,
        clock);
  }

  public ProxyRequestHandler(
      RoutePolicy routePolicy,
      RateLimiterPort rateLimiter,
      TokenVerifierPort tokenVerifier,
      UpstreamProxyPort upstreamProxy,
      IdentityRevocationPort revocationPort,
      int maxBodyBytes,
      int maxWebhookBodyBytes,
      Clock clock) {
    this.routePolicy = Objects.requireNonNull(routePolicy, "routePolicy required");
    this.rateLimiter = Objects.requireNonNull(rateLimiter, "rateLimiter required");
    this.tokenVerifier = Objects.requireNonNull(tokenVerifier, "tokenVerifier required");
    this.upstreamProxy = Objects.requireNonNull(upstreamProxy, "upstreamProxy required");
    this.revocationPort = revocationPort == null ? IdentityRevocationPort.NOOP : revocationPort;
    this.maxBodyBytes = maxBodyBytes;
    this.maxWebhookBodyBytes = maxWebhookBodyBytes;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ProxyRequestResult handle(ProxyRequestCommand command) {
    Objects.requireNonNull(command, "command required");
    String canonicalPath = RoutePolicy.canonicalizePath(command.path());
    RouteDecision decision = routePolicy.resolve(command.method(), command.path());
    if (decision.target() == RouteTarget.BLOCKED_INTERNAL) {
      return problem(403, "FORBIDDEN_EDGE_ROUTE", "Internal or malformed path forbidden at edge");
    }
    if (decision.target() == RouteTarget.NOT_FOUND) {
      return problem(404, "ROUTE_NOT_FOUND", "No route matches " + canonicalPath);
    }

    int limit = decision.webhookRawPassthrough() ? maxWebhookBodyBytes : maxBodyBytes;
    if (command.bodyByteLength() > limit) {
      return problem(413, "PAYLOAD_TOO_LARGE", "Request body exceeds edge limit");
    }

    if (countAuthorizationHeaders(command.headers()) > 1) {
      return problem(401, "UNAUTHORIZED", "Multiple Authorization headers are forbidden");
    }

    Instant now = clock.instant();
    String bearer = extractBearerToken(command.headers());
    Optional<VerifiedActor> verified = Optional.empty();
    if (!decision.webhookRawPassthrough() && bearer != null) {
      verified = tokenVerifier.verify(bearer, now);
      if (decision.authRequired() && verified.isEmpty()) {
        return problem(401, "UNAUTHORIZED", "Invalid or expired bearer token");
      }
      if (verified.isPresent()
          && revocationPort.isRevoked(
              verified.get().userId(), verified.get().eligibilityVersion(), now)) {
        return problem(
            403,
            "ACCOUNT_REVOKED_OR_STALE",
            "User session has been revoked or eligibility superseded");
      }
    } else if (decision.authRequired()) {
      return problem(401, "UNAUTHORIZED", "Bearer token required");
    }

    String rateKey =
        verified.map(v -> "u:" + v.userId()).orElse("ip:" + command.clientIp())
            + ":"
            + decision.target().name();
    if (!rateLimiter.tryAcquire(rateKey, now)) {
      return problem(429, "RATE_LIMITED", "Edge rate limit exceeded");
    }

    Map<String, List<String>> outboundHeaders = new LinkedHashMap<>();
    for (Map.Entry<String, List<String>> entry : command.headers().entrySet()) {
      String lower = entry.getKey().toLowerCase(Locale.ROOT);
      if (STRIPPED_REQUEST_HEADERS.contains(lower)) {
        continue;
      }
      if (!decision.webhookRawPassthrough()
          && "authorization".equals(lower)
          && verified.isEmpty()) {
        continue;
      }
      outboundHeaders.put(entry.getKey(), List.copyOf(entry.getValue()));
    }

    UpstreamResponse upstream =
        upstreamProxy.forward(
            decision.target(),
            command.method(),
            canonicalPath,
            command.rawQuery(),
            outboundHeaders,
            command.rawLatin1Body(),
            decision.sseStream());

    Map<String, List<String>> responseHeaders = new LinkedHashMap<>(upstream.headers());
    responseHeaders.put("X-Content-Type-Options", List.of("nosniff"));
    responseHeaders.put("X-Frame-Options", List.of("DENY"));
    if (decision.noStoreResponse()) {
      responseHeaders.put("Cache-Control", List.of("no-store"));
    }
    return new ProxyRequestResult(
        upstream.statusCode(), responseHeaders, upstream.rawLatin1Body(), decision.sseStream());
  }

  private static int countAuthorizationHeaders(Map<String, List<String>> headers) {
    int count = 0;
    for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
      if ("authorization".equalsIgnoreCase(entry.getKey())) {
        count += entry.getValue().size();
      }
    }
    return count;
  }

  private static String extractBearerToken(Map<String, List<String>> headers) {
    for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
      if ("authorization".equalsIgnoreCase(entry.getKey()) && !entry.getValue().isEmpty()) {
        String raw = entry.getValue().getFirst();
        if (raw != null && raw.startsWith("Bearer ")) {
          return raw.substring(7).trim();
        }
      }
    }
    return null;
  }

  private static ProxyRequestResult problem(int status, String code, String detail) {
    String safeDetail = detail == null ? "" : detail.replace("\"", "'").replace("\\", "/");
    String json =
        "{\"type\":\"about:blank\",\"title\":\""
            + code
            + "\",\"status\":"
            + status
            + ",\"detail\":\""
            + safeDetail
            + "\",\"code\":\""
            + code
            + "\"}";
    Map<String, List<String>> headers = new LinkedHashMap<>();
    headers.put("Content-Type", List.of("application/problem+json"));
    headers.put("Cache-Control", List.of("no-store"));
    headers.put("X-Content-Type-Options", List.of("nosniff"));
    headers.put("X-Frame-Options", List.of("DENY"));
    if (status == 429) {
      headers.put("Retry-After", List.of("60"));
    }
    return new ProxyRequestResult(status, headers, json, false);
  }
}
