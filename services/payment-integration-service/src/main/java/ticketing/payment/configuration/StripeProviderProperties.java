package ticketing.payment.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketing.payment.stripe")
public record StripeProviderProperties(
    String secretKey,
    String webhookSigningSecret,
    String apiBaseUrl,
    String egressGatewayUrl,
    String egressAuthToken,
    long webhookToleranceSeconds) {
  public boolean isConfigured() {
    return secretKey != null && !secretKey.isBlank();
  }

  public long effectiveToleranceSeconds() {
    return webhookToleranceSeconds > 0 ? webhookToleranceSeconds : 300L;
  }

  public String effectiveApiBaseUrl() {
    return apiBaseUrl != null && !apiBaseUrl.isBlank() ? apiBaseUrl : "https://api.stripe.com";
  }

  public String effectiveEgressAuthToken() {
    return egressAuthToken != null ? egressAuthToken.trim() : "";
  }
}
