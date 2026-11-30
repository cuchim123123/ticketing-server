package ticketing.identity.configuration;

import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import ticketing.identity.modules.account.infrastructure.security.HmacJwtAccessTokenService;

@Configuration
public class SecurityConfiguration {

  @Bean
  SecurityFilterChain securityFilterChain(
      HttpSecurity http, HmacJwtAccessTokenService tokenService, Clock clock) throws Exception {
    return http.csrf(AbstractHttpConfigurer::disable)
        .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .authorizeHttpRequests(
            auth ->
                auth.requestMatchers(
                        "/api/v1/auth/**", "/actuator/health/**", "/actuator/prometheus")
                    .permitAll()
                    .requestMatchers("/api/v1/admin/**")
                    .hasRole("ORGANIZER_ADMIN")
                    .requestMatchers("/api/v1/users/**")
                    .authenticated()
                    .anyRequest()
                    .denyAll())
        .addFilterBefore(
            new BearerTokenFilter(tokenService, clock), UsernamePasswordAuthenticationFilter.class)
        .build();
  }
}
