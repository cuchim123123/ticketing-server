package ticketing.ticketing.configuration;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.ticketing.signing")
public record TicketingSigningProperties(
    String keyId,
    String privateKeyPem,
    String publicKeyPem,
    Map<String, String> verificationPublicKeysPem,
    boolean allowEphemeralKey) {
  public TicketingSigningProperties {
    verificationPublicKeysPem =
        verificationPublicKeysPem == null ? Map.of() : Map.copyOf(verificationPublicKeysPem);
  }

  public String effectiveKeyId() {
    return keyId != null && !keyId.isBlank() ? keyId.trim() : "es256-ticket-key-v1";
  }
}
