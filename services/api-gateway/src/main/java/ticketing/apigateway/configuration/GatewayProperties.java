package ticketing.apigateway.configuration;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.gateway")
public record GatewayProperties(
    @NotBlank String jwtIssuer,
    @NotBlank String jwtAudience,
    String jwtPublicKeyPem,
    String jwtJwksUri,
    List<String> allowedOrigins,
    @Min(1024) int maxBodyBytes,
    @Min(1024) int maxWebhookBodyBytes,
    @Min(1) int rateLimitPerMinute,
    @Min(500) int upstreamTimeoutMs,
    String kafkaBootstrapServers,
    String identityEventsTopic,
    Boolean kafkaRevocationEnabled,
    String instanceId,
    List<String> trustedProxies,
    Map<String, String> upstreams) {
  public GatewayProperties {
    allowedOrigins = allowedOrigins == null ? List.of() : List.copyOf(allowedOrigins);
    trustedProxies = trustedProxies == null ? List.of() : List.copyOf(trustedProxies);
    upstreams = upstreams == null ? Map.of() : Map.copyOf(upstreams);
  }

  public boolean effectiveKafkaRevocationEnabled() {
    return kafkaRevocationEnabled == null || kafkaRevocationEnabled;
  }

  public String effectiveIdentityEventsTopic() {
    return (identityEventsTopic == null || identityEventsTopic.isBlank())
        ? "ticketing.identity.events.v1"
        : identityEventsTopic.trim();
  }

  public Set<String> effectiveTrustedProxies() {
    return trustedProxies.stream()
        .filter(s -> s != null && !s.isBlank())
        .map(String::trim)
        .collect(Collectors.toUnmodifiableSet());
  }
}
