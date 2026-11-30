package ticketing.apigateway.configuration;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.util.List;
import java.util.Map;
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
    Map<String, String> upstreams) {
  public GatewayProperties {
    allowedOrigins = allowedOrigins == null ? List.of() : List.copyOf(allowedOrigins);
    upstreams = upstreams == null ? Map.of() : Map.copyOf(upstreams);
  }
}
