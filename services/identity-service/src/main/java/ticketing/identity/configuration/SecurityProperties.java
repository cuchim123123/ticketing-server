package ticketing.identity.configuration;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.security")
public record SecurityProperties(
    @NotBlank String issuer,
    @NotBlank String audience,
    @NotBlank String keyId,
    String privateKeyPem,
    Map<String, String> verificationPublicKeysPem,
    Boolean allowEphemeralKeyGeneration,
    @NotNull Duration accessTokenTtl,
    @NotNull Duration refreshTokenTtl,
    @NotNull Duration authorizationLeaseTtl) {
  public SecurityProperties {
    verificationPublicKeysPem =
        verificationPublicKeysPem == null ? Map.of() : Map.copyOf(verificationPublicKeysPem);
    if (accessTokenTtl != null && (accessTokenTtl.isNegative() || accessTokenTtl.isZero())) {
      throw new IllegalArgumentException("accessTokenTtl must be positive");
    }
    if (refreshTokenTtl != null && (refreshTokenTtl.isNegative() || refreshTokenTtl.isZero())) {
      throw new IllegalArgumentException("refreshTokenTtl must be positive");
    }
    if (authorizationLeaseTtl != null
        && (authorizationLeaseTtl.isNegative()
            || authorizationLeaseTtl.isZero()
            || authorizationLeaseTtl.toSeconds() > 15)) {
      throw new IllegalArgumentException("authorizationLeaseTtl must be between 1s and 15s");
    }
  }

  public boolean isAllowEphemeralKeyGeneration() {
    return Boolean.TRUE.equals(allowEphemeralKeyGeneration);
  }

  @Override
  public String toString() {
    return "SecurityProperties[issuer="
        + issuer
        + ", audience="
        + audience
        + ", keyId="
        + keyId
        + ", accessTokenTtl="
        + accessTokenTtl
        + ", refreshTokenTtl="
        + refreshTokenTtl
        + ", authorizationLeaseTtl="
        + authorizationLeaseTtl
        + "]";
  }
}
