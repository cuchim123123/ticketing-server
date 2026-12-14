package ticketing.admission.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

public final class BearerTokenFilter extends OncePerRequestFilter {
  private final RsaJwtVerifier jwtVerifier;
  private final IdentityRevocationChecker revocationTracker;
  private final Clock clock;

  public BearerTokenFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    this(jwtVerifier, null, clock);
  }

  public BearerTokenFilter(
      RsaJwtVerifier jwtVerifier, IdentityRevocationChecker revocationTracker, Clock clock) {
    this.jwtVerifier = Objects.requireNonNull(jwtVerifier, "jwtVerifier required");
    this.revocationTracker = revocationTracker;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    List<String> authHeaders = Collections.list(request.getHeaders("Authorization"));
    if (authHeaders.size() > 1) {
      response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
      response.setContentType("application/problem+json");
      response
          .getWriter()
          .write(
              "{\"title\":\"Unauthorized\",\"status\":401,\"detail\":\"Multiple Authorization"
                  + " headers are forbidden\"}");
      return;
    }
    String header = authHeaders.isEmpty() ? null : authHeaders.getFirst();
    if (header != null && header.startsWith("Bearer ")) {
      Instant now = clock.instant();
      Optional<RsaJwtVerifier.VerifiedPrincipal> verifiedOpt =
          jwtVerifier.verify(header.substring(7).trim(), now);
      if (verifiedOpt.isPresent()) {
        RsaJwtVerifier.VerifiedPrincipal verified = verifiedOpt.get();
        if (revocationTracker != null
            && revocationTracker.isUserRevoked(
                verified.userId(), verified.eligibilityVersion(), now)) {
          response.setStatus(HttpServletResponse.SC_FORBIDDEN);
          response.setContentType("application/problem+json");
          response
              .getWriter()
              .write(
                  "{\"title\":\"Forbidden\",\"status\":403,\"code\":\"ACCOUNT_REVOKED_OR_STALE\","
                      + "\"detail\":\"User session has been revoked or eligibility superseded\"}");
          return;
        }
        Set<String> activeGroups =
            revocationTracker == null
                ? verified.groups()
                : revocationTracker.filterActiveGroups(verified.userId(), verified.groups(), now);
        var authorities =
            verified.roles().stream().map(r -> new SimpleGrantedAuthority("ROLE_" + r)).toList();
        var auth =
            new UsernamePasswordAuthenticationToken(
                verified.userId().toString(), null, authorities);
        auth.setDetails(activeGroups);
        SecurityContextHolder.getContext().setAuthentication(auth);
      }
    }
    filterChain.doFilter(request, response);
  }
}
