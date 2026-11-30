package ticketing.paymentegress.modules.egress.application.ports.outbound;

import java.time.Duration;
import java.util.Map;
import ticketing.paymentegress.modules.egress.application.models.OutboundProviderResponse;
import ticketing.paymentegress.modules.egress.domain.valueobjects.ValidatedEndpoint;

public interface OutboundHttpsClient {
  OutboundProviderResponse execute(
      String method,
      ValidatedEndpoint target,
      Map<String, String> headers,
      String body,
      Duration timeout);
}
