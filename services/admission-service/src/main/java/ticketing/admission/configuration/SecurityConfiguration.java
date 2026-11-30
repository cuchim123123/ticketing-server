package ticketing.admission.configuration;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

@Configuration
public class SecurityConfiguration {
  @Bean
  SecurityFilterChain admissionSecurityFilterChain(
      HttpSecurity http, BearerTokenFilter bearerTokenFilter) throws Exception {
    return http.csrf(csrf -> csrf.disable())
        .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .authorizeHttpRequests(
            auth ->
                auth.requestMatchers("/actuator/**")
                    .permitAll()
                    .requestMatchers(HttpMethod.GET, "/api/v1/waiting-rooms/*/snapshot")
                    .permitAll()
                    .requestMatchers("/api/v1/admin/**")
                    .hasAnyRole("ORGANIZER_ADMIN", "INTERNAL_SERVICE")
                    .anyRequest()
                    .authenticated())
        .addFilterBefore(bearerTokenFilter, UsernamePasswordAuthenticationFilter.class)
        .build();
  }
}
