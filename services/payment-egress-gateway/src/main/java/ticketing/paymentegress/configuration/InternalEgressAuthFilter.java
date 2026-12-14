package ticketing.paymentegress.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Authenticates internal callers to the Payment Egress Gateway using constant-time shared service
 * tokens supporting comma-separated dual-token rotation (active,next) outside test mode so the
 * egress proxy is never an open SSRF surface (ISS-021 / AUD-18).
 */
public final class InternalEgressAuthFilter extends OncePerRequestFilter {
  private final List<byte[]> expectedTokens;
  private final boolean enforceAuth;

  public InternalEgressAuthFilter(String internalAuthToken, boolean allowInsecureLocalForTests) {
    List<byte[]> parsed = new ArrayList<>();
    if (internalAuthToken != null && !internalAuthToken.isBlank()) {
      for (String raw : internalAuthToken.split(",")) {
        String trimmed = raw.trim();
        if (!trimmed.isEmpty()) {
          parsed.add(trimmed.getBytes(StandardCharsets.UTF_8));
        }
      }
    }
    if (parsed.isEmpty() && !allowInsecureLocalForTests) {
      throw new IllegalStateException(
          "ticketing.egress.internal-auth-token must be configured outside test mode (ISS-021)");
    }
    this.enforceAuth = !parsed.isEmpty();
    this.expectedTokens = List.copyOf(parsed);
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
    if (!enforceAuth) {
      filterChain.doFilter(request, response);
      return;
    }
    String presented = request.getHeader("X-Internal-Egress-Token");
    if (presented == null || presented.isBlank()) {
      String auth = request.getHeader("Authorization");
      if (auth != null && auth.startsWith("Bearer ")) {
        presented = auth.substring(7).trim();
      }
    }
    boolean matched = false;
    if (presented != null) {
      byte[] candidate = presented.trim().getBytes(StandardCharsets.UTF_8);
      for (byte[] expected : expectedTokens) {
        matched |= MessageDigest.isEqual(candidate, expected);
      }
    }
    if (!matched) {
      response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
      response.setContentType("application/problem+json");
      response
          .getOutputStream()
          .write(
              "{\"type\":\"about:blank\",\"title\":\"UNAUTHORIZED\",\"status\":401,\"detail\":\"Internal egress authentication required\",\"code\":\"UNAUTHORIZED\"}"
                  .getBytes(StandardCharsets.UTF_8));
      return;
    }
    filterChain.doFilter(request, response);
  }
}
