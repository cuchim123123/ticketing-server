package ticketing.paymentegress.configuration;

import jakarta.validation.constraints.Min;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.egress")
public record EgressProperties(
    Set<String> allowedHosts,
    boolean allowInsecureLocalForTests,
    @Min(100) int defaultTimeoutMs,
    @Min(100) int maxTimeoutMs) {
  public EgressProperties {
    allowedHosts = allowedHosts == null ? Set.of() : Set.copyOf(allowedHosts);
  }
}
