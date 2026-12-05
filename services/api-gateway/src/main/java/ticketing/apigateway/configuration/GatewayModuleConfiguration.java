package ticketing.apigateway.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestHandler;
import ticketing.apigateway.modules.routing.application.ports.outbound.RateLimiterPort;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;
import ticketing.apigateway.modules.routing.application.ports.outbound.UpstreamProxyPort;
import ticketing.apigateway.modules.routing.domain.policies.RoutePolicy;
import ticketing.apigateway.modules.routing.domain.valueobjects.RouteTarget;
import ticketing.apigateway.modules.routing.infrastructure.http.HttpClientUpstreamProxyAdapter;
import ticketing.apigateway.modules.routing.infrastructure.ratelimit.ConcurrentEdgeRateLimiter;
import ticketing.apigateway.modules.routing.infrastructure.security.RsaJwksTokenVerifier;

@Configuration
public class GatewayModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  RoutePolicy routePolicy() {
    return new RoutePolicy();
  }

  @Bean
  RateLimiterPort edgeRateLimiter(GatewayProperties props) {
    return new ConcurrentEdgeRateLimiter(props.rateLimitPerMinute());
  }

  @Bean
  TokenVerifierPort tokenVerifierPort(GatewayProperties props, ObjectMapper objectMapper) {
    return new RsaJwksTokenVerifier(
        props.jwtIssuer(),
        props.jwtAudience(),
        props.jwtPublicKeyPem(),
        props.jwtJwksUri(),
        objectMapper);
  }

  @Bean
  UpstreamProxyPort upstreamProxyPort(GatewayProperties props) {
    Map<RouteTarget, String> urls = new EnumMap<>(RouteTarget.class);
    for (Map.Entry<String, String> entry : props.upstreams().entrySet()) {
      try {
        RouteTarget target = RouteTarget.valueOf(entry.getKey().trim().toUpperCase(Locale.ROOT));
        urls.put(target, entry.getValue());
      } catch (IllegalArgumentException ignored) {
        continue;
      }
    }
    return new HttpClientUpstreamProxyAdapter(urls, Duration.ofMillis(props.upstreamTimeoutMs()));
  }

  @Bean
  ProxyRequestHandler proxyRequestHandler(
      RoutePolicy routePolicy,
      RateLimiterPort rateLimiter,
      TokenVerifierPort tokenVerifier,
      UpstreamProxyPort upstreamProxy,
      GatewayProperties props,
      Clock clock) {
    return new ProxyRequestHandler(
        routePolicy,
        rateLimiter,
        tokenVerifier,
        upstreamProxy,
        props.maxBodyBytes(),
        props.maxWebhookBodyBytes(),
        clock);
  }

  @Bean
  EdgeProxyFilter edgeProxyFilter(
      ProxyRequestHandler handler,
      RoutePolicy routePolicy,
      TokenVerifierPort tokenVerifier,
      GatewayProperties props,
      Clock clock) {
    String projectionUrl = props.upstreams().getOrDefault("projection", "");
    return new EdgeProxyFilter(
        handler,
        routePolicy,
        tokenVerifier,
        projectionUrl,
        props.allowedOrigins(),
        props.maxBodyBytes(),
        props.maxWebhookBodyBytes(),
        clock);
  }

  @Bean
  WebMvcConfigurer gatewayCorsConfigurer(GatewayProperties props) {
    String[] origins = props.allowedOrigins().toArray(String[]::new);
    return new WebMvcConfigurer() {
      @Override
      public void addCorsMappings(CorsRegistry registry) {
        if (origins.length > 0) {
          registry
              .addMapping("/api/v1/**")
              .allowedOrigins(origins)
              .allowedMethods("GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS")
              .allowedHeaders("*")
              .allowCredentials(true)
              .maxAge(3600);
        }
      }
    };
  }
}
