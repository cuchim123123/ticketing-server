package ticketing.ticketing.configuration;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

@Configuration
public class SecurityConfiguration {
  @Bean
  SecurityFilterChain securityFilterChain(HttpSecurity http, BearerTokenFilter bearerTokenFilter)
      throws Exception {
    return http.csrf(AbstractHttpConfigurer::disable)
        .sessionManagement(
            session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .authorizeHttpRequests(
            auth ->
                auth.requestMatchers("/actuator/health/**", "/actuator/prometheus")
                    .permitAll()
                    .requestMatchers("/api/v1/gate/**")
                    .hasAnyRole("GATE_OPERATOR", "ORGANIZER_ADMIN")
                    .requestMatchers("/api/v1/internal/**")
                    .hasAnyRole("ORGANIZER_ADMIN", "INTERNAL_SERVICE")
                    .anyRequest()
                    .authenticated())
        .addFilterBefore(bearerTokenFilter, UsernamePasswordAuthenticationFilter.class)
        .build();
  }
}
