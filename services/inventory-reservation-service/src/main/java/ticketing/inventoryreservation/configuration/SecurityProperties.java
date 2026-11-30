package ticketing.inventoryreservation.configuration;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.security")
public record SecurityProperties(
    @NotBlank String issuer, @NotBlank String audience, String publicKeyPem, String jwksUri) {}
