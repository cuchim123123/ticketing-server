package ticketing.payment.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

public final class BearerTokenFilter extends OncePerRequestFilter {
  private final RsaJwtVerifier jwtVerifier;
  private final Clock clock;

  public BearerTokenFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    this.jwtVerifier = Objects.requireNonNull(jwtVerifier, "jwtVerifier required");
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
      response.setCharacterEncoding(StandardCharsets.UTF_8.name());
      response
          .getWriter()
          .write(
              "{\"title\":\"Unauthorized\",\"status\":401,"
                  + "\"detail\":\"Multiple Authorization headers are forbidden\"}");
      return;
    }
    String header = authHeaders.isEmpty() ? null : authHeaders.getFirst();
    if (header != null && header.startsWith("Bearer ")) {
      String token = header.substring(7).trim();
      jwtVerifier
          .verify(token, clock.instant())
          .ifPresent(
              verified -> {
                var authorities =
                    verified.roles().stream()
                        .map(role -> new SimpleGrantedAuthority("ROLE_" + role))
                        .toList();
                var auth =
                    new UsernamePasswordAuthenticationToken(
                        verified.userId().toString(), null, authorities);
                SecurityContextHolder.getContext().setAuthentication(auth);
              });
    }
    filterChain.doFilter(request, response);
  }
}
