package ticketing.paymentegress.modules.egress.infrastructure.http;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import ticketing.paymentegress.modules.egress.application.models.OutboundProviderResponse;
import ticketing.paymentegress.modules.egress.application.ports.outbound.OutboundHttpsClient;
import ticketing.paymentegress.modules.egress.domain.exceptions.EgressPolicyViolationException;
import ticketing.paymentegress.modules.egress.domain.valueobjects.ValidatedEndpoint;

public final class JdkOutboundHttpsClient implements OutboundHttpsClient {
  private final boolean allowInsecureLocalForTests;
  private final HttpClient httpClient;

  public JdkOutboundHttpsClient(boolean allowInsecureLocalForTests) {
    this.allowInsecureLocalForTests = allowInsecureLocalForTests;
    this.httpClient =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
  }

  @Override
  public OutboundProviderResponse execute(
      String method,
      ValidatedEndpoint target,
      Map<String, String> headers,
      String body,
      Duration timeout) {
    validateResolvedIp(target.host());
    HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(target.fullUrl())).timeout(timeout);
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      String lower = entry.getKey().toLowerCase(Locale.ROOT);
      if (!"host".equals(lower) && !"content-length".equals(lower)) {
        req.header(entry.getKey(), entry.getValue());
      }
    }
    HttpRequest.BodyPublisher publisher =
        (body != null && !body.isEmpty())
            ? HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8)
            : HttpRequest.BodyPublishers.noBody();
    req.method(method.trim().toUpperCase(Locale.ROOT), publisher);

    try {
      HttpResponse<String> response =
          httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      if (response.statusCode() >= 300 && response.statusCode() < 400) {
        throw new EgressPolicyViolationException("Outbound redirects are forbidden");
      }
      Map<String, String> respHeaders = new LinkedHashMap<>();
      response
          .headers()
          .map()
          .forEach(
              (k, v) -> {
                if (!v.isEmpty()) {
                  respHeaders.put(k, v.getFirst());
                }
              });
      return new OutboundProviderResponse(response.statusCode(), respHeaders, response.body());
    } catch (IOException ex) {
      return new OutboundProviderResponse(502, Map.of(), "{\"error\":\"EGRESS_TRANSPORT_FAILED\"}");
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      return new OutboundProviderResponse(504, Map.of(), "{\"error\":\"EGRESS_INTERRUPTED\"}");
    }
  }

  private void validateResolvedIp(String host) {
    try {
      InetAddress[] addresses = InetAddress.getAllByName(host);
      for (InetAddress addr : addresses) {
        if (addr.isLinkLocalAddress() || addr.isAnyLocalAddress() || addr.isMulticastAddress()) {
          throw new EgressPolicyViolationException("Resolved IP forbidden by SSRF guard");
        }
        if (!allowInsecureLocalForTests
            && (addr.isLoopbackAddress() || addr.isSiteLocalAddress())) {
          throw new EgressPolicyViolationException("Private/loopback resolved IP forbidden");
        }
      }
    } catch (IOException ex) {
      throw new EgressPolicyViolationException("Unable to resolve egress host: " + host);
    }
  }
}
