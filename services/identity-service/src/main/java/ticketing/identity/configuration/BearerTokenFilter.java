package ticketing.identity.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Clock;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.identity.modules.account.infrastructure.security.RsaJwtAccessTokenService;

public final class BearerTokenFilter extends OncePerRequestFilter {
  private static final String BEARER_PREFIX = "Bearer ";

  private final RsaJwtAccessTokenService tokenService;
  private final Clock clock;

  public BearerTokenFilter(RsaJwtAccessTokenService tokenService, Clock clock) {
    this.tokenService = Objects.requireNonNull(tokenService, "tokenService must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    List<String> authHeaders = Collections.list(request.getHeaders(HttpHeaders.AUTHORIZATION));
    if (authHeaders.size() > 1) {
      response.sendError(
          HttpServletResponse.SC_UNAUTHORIZED, "Multiple Authorization headers are forbidden");
      return;
    }
    String header = authHeaders.isEmpty() ? null : authHeaders.getFirst();
    if (header != null && header.startsWith(BEARER_PREFIX)) {
      String token = header.substring(BEARER_PREFIX.length()).trim();
      tokenService
          .verify(token, clock.instant())
          .ifPresent(
              verified -> {
                List<SimpleGrantedAuthority> authorities =
                    verified.roles().stream()
                        .map(role -> new SimpleGrantedAuthority("ROLE_" + role))
                        .toList();
                var authentication =
                    new UsernamePasswordAuthenticationToken(
                        verified.userId().toString(), null, authorities);
                SecurityContextHolder.getContext().setAuthentication(authentication);
              });
    }
    filterChain.doFilter(request, response);
  }
}
