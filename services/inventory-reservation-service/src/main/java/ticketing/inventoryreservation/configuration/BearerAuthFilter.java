package ticketing.inventoryreservation.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.time.Clock;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.CallerContextPort;

public final class BearerAuthFilter extends OncePerRequestFilter implements CallerContextPort {
  private static final ThreadLocal<AuthenticatedCaller> CURRENT_CALLER = new ThreadLocal<>();

  private final RsaJwtVerifier jwtVerifier;
  private final Clock clock;

  public BearerAuthFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    this.jwtVerifier = Objects.requireNonNull(jwtVerifier, "jwtVerifier required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  @Override
  public Optional<AuthenticatedCaller> currentCaller() {
    return Optional.ofNullable(CURRENT_CALLER.get());
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest request) {
    String path = request.getRequestURI();
    return path == null || !path.startsWith("/api/v1/");
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    List<String> authHeaders = Collections.list(request.getHeaders("Authorization"));
    if (authHeaders.size() != 1) {
      writeError(response, 401, "UNAUTHORIZED", "Single Bearer Authorization header required");
      return;
    }
    String header = authHeaders.getFirst();
    if (header == null || !header.startsWith("Bearer ")) {
      writeError(response, 401, "UNAUTHORIZED", "Bearer token required");
      return;
    }
    Optional<RsaJwtVerifier.VerifiedPrincipal> verified =
        jwtVerifier.verify(header.substring(7).trim(), clock.instant());
    if (verified.isEmpty()) {
      writeError(response, 401, "UNAUTHORIZED", "Invalid or expired bearer token");
      return;
    }
    RsaJwtVerifier.VerifiedPrincipal actor = verified.get();
    String path = request.getRequestURI();
    if (path.startsWith("/api/v1/internal/") && !actor.roles().contains("INTERNAL_SERVICE")) {
      writeError(response, 403, "FORBIDDEN", "INTERNAL_SERVICE role required");
      return;
    }
    if (path.startsWith("/api/v1/admin/") && !actor.roles().contains("ORGANIZER_ADMIN")) {
      writeError(response, 403, "FORBIDDEN", "ORGANIZER_ADMIN role required");
      return;
    }
    AuthenticatedCaller caller =
        new AuthenticatedCaller(
            actor.userId(),
            actor.roles(),
            actor.expiresAt(),
            actor.groups(),
            actor.campaignId(),
            actor.scope());
    Principal principal = () -> actor.userId().toString();
    CURRENT_CALLER.set(caller);
    try {
      filterChain.doFilter(new PrincipalRequestWrapper(request, principal), response);
    } finally {
      CURRENT_CALLER.remove();
    }
  }

  private static final class PrincipalRequestWrapper extends HttpServletRequestWrapper {
    private final Principal principal;

    private PrincipalRequestWrapper(HttpServletRequest request, Principal principal) {
      super(request);
      this.principal = principal;
    }

    @Override
    public Principal getUserPrincipal() {
      return principal;
    }
  }

  private static void writeError(
      HttpServletResponse response, int status, String code, String detail) throws IOException {
    response.setStatus(status);
    response.setContentType("application/problem+json");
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
    response.getOutputStream().write(json.getBytes(StandardCharsets.UTF_8));
  }
}
