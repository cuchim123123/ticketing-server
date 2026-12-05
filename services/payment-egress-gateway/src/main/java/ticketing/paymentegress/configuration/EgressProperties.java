package ticketing.paymentegress.configuration;

import jakarta.validation.constraints.Min;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.egress")
public record EgressProperties(
    Set<String> allowedHosts,
    Map<String, Set<String>> providerAllowedHosts,
    String internalAuthToken,
    boolean allowInsecureLocalForTests,
    @Min(100) int defaultTimeoutMs,
    @Min(100) int maxTimeoutMs,
    Integer maxResponseBytes) {
  public EgressProperties {
    allowedHosts = allowedHosts == null ? Set.of() : Set.copyOf(allowedHosts);
    providerAllowedHosts =
        providerAllowedHosts == null ? Map.of() : Map.copyOf(providerAllowedHosts);
  }

  public int effectiveMaxResponseBytes() {
    return (maxResponseBytes == null || maxResponseBytes < 1024) ? 1_048_576 : maxResponseBytes;
  }

  @Override
  public String toString() {
    return "EgressProperties[allowedHosts="
        + allowedHosts
        + ", allowInsecureLocalForTests="
        + allowInsecureLocalForTests
        + ", defaultTimeoutMs="
        + defaultTimeoutMs
        + ", maxTimeoutMs="
        + maxTimeoutMs
        + "]";
  }
}
