package ticketing.paymentegress.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Authenticates internal callers to the Payment Egress Gateway using a constant-time shared service
 * token (required outside test mode so the egress proxy is never an open SSRF surface).
 */
public final class InternalEgressAuthFilter extends OncePerRequestFilter {
  private final byte[] expectedTokenBytes;
  private final boolean enforceAuth;

  public InternalEgressAuthFilter(String internalAuthToken, boolean allowInsecureLocalForTests) {
    boolean hasToken = internalAuthToken != null && !internalAuthToken.isBlank();
    if (!hasToken && !allowInsecureLocalForTests) {
      throw new IllegalStateException(
          "ticketing.egress.internal-auth-token must be configured outside test mode (ISS-021)");
    }
    this.enforceAuth = hasToken;
    this.expectedTokenBytes =
        hasToken ? internalAuthToken.trim().getBytes(StandardCharsets.UTF_8) : new byte[0];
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
    if (presented == null
        || !MessageDigest.isEqual(
            presented.trim().getBytes(StandardCharsets.UTF_8), expectedTokenBytes)) {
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
