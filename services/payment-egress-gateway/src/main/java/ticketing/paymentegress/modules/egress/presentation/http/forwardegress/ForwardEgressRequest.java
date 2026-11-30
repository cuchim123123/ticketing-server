package ticketing.paymentegress.modules.egress.presentation.http.forwardegress;

import jakarta.validation.constraints.NotBlank;
import java.util.Map;

public record ForwardEgressRequest(
    @NotBlank String providerCode,
    @NotBlank String method,
    @NotBlank String targetUrl,
    Map<String, String> headers,
    String body,
    Integer timeoutMs) {
  public ForwardEgressRequest {
    headers = headers == null ? Map.of() : Map.copyOf(headers);
  }
}
