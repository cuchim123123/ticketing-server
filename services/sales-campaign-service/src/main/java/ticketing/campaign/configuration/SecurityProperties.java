package ticketing.campaign.configuration;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.security")
public record SecurityProperties(
    @NotBlank String issuer, @NotBlank @Size(min = 32) String signingSecret) {}
