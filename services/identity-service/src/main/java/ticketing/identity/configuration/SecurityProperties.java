package ticketing.identity.configuration;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.security")
public record SecurityProperties(
    @NotBlank String issuer,
    @NotBlank @Size(min = 32) String signingSecret,
    @NotNull Duration accessTokenTtl,
    @NotNull Duration refreshTokenTtl) {
  public SecurityProperties {
    if (accessTokenTtl != null && (accessTokenTtl.isNegative() || accessTokenTtl.isZero())) {
      throw new IllegalArgumentException("accessTokenTtl must be positive");
    }
    if (refreshTokenTtl != null && (refreshTokenTtl.isNegative() || refreshTokenTtl.isZero())) {
      throw new IllegalArgumentException("refreshTokenTtl must be positive");
    }
  }

  @Override
  public String toString() {
    return "SecurityProperties[issuer="
        + issuer
        + ", accessTokenTtl="
        + accessTokenTtl
        + ", refreshTokenTtl="
        + refreshTokenTtl
        + "]";
  }
}
