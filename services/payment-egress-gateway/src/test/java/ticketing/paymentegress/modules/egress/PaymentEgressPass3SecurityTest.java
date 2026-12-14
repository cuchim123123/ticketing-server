package ticketing.paymentegress.modules.egress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import ticketing.paymentegress.configuration.EgressProperties;
import ticketing.paymentegress.configuration.InternalEgressAuthFilter;
import ticketing.paymentegress.modules.egress.application.models.OutboundProviderResponse;
import ticketing.paymentegress.modules.egress.domain.valueobjects.ValidatedEndpoint;
import ticketing.paymentegress.modules.egress.infrastructure.http.JdkOutboundHttpsClient;

final class PaymentEgressPass3SecurityTest {

  @Test
  void aud18CapsResponseSizeAt2MiBAndReturnsStructured502OnOversizedUpstreamBody()
      throws Exception {
    EgressProperties huge =
        new EgressProperties(Set.of("127.0.0.1"), Map.of(), "tok", true, 10_000, 16, 50_000_000);
    assertEquals(2_097_152, huge.effectiveMaxResponseBytes());
    EgressProperties defaultProp =
        new EgressProperties(Set.of("127.0.0.1"), Map.of(), "tok", true, 10_000, 16, null);
    assertEquals(1_048_576, defaultProp.effectiveMaxResponseBytes());

    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/oversize",
        ex -> {
          byte[] payload = new byte[8192];
          java.util.Arrays.fill(payload, (byte) 'A');
          ex.sendResponseHeaders(200, payload.length);
          ex.getResponseBody().write(payload);
          ex.close();
        });
    server.start();
    try {
      int port = server.getAddress().getPort();
      JdkOutboundHttpsClient client = new JdkOutboundHttpsClient(true, 2048);
      ValidatedEndpoint endpoint =
          new ValidatedEndpoint(
              "http",
              "127.0.0.1",
              port,
              "/oversize",
              "/oversize",
              "http://127.0.0.1:" + port + "/oversize");
      OutboundProviderResponse resp =
          client.execute("GET", endpoint, Map.of(), "", Duration.ofSeconds(3));
      assertEquals(502, resp.statusCode());
      assertTrue(resp.body().contains("EGRESS_RESPONSE_TOO_LARGE"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void aud18DualTokenRotationAcceptsActiveAndNextTokensAndRejectsUnknownToken() throws Exception {
    InternalEgressAuthFilter filter =
        new InternalEgressAuthFilter("active-token-v1, next-token-v2", false);

    MockHttpServletRequest req1 = new MockHttpServletRequest("POST", "/api/v1/egress/forward");
    req1.addHeader("X-Internal-Egress-Token", "active-token-v1");
    MockHttpServletResponse resp1 = new MockHttpServletResponse();
    filter.doFilter(req1, resp1, new MockFilterChain());
    assertEquals(200, resp1.getStatus());

    MockHttpServletRequest req2 = new MockHttpServletRequest("POST", "/api/v1/egress/forward");
    req2.addHeader("Authorization", "Bearer next-token-v2");
    MockHttpServletResponse resp2 = new MockHttpServletResponse();
    filter.doFilter(req2, resp2, new MockFilterChain());
    assertEquals(200, resp2.getStatus());

    MockHttpServletRequest req3 = new MockHttpServletRequest("POST", "/api/v1/egress/forward");
    req3.addHeader("X-Internal-Egress-Token", "forged-token");
    MockHttpServletResponse resp3 = new MockHttpServletResponse();
    filter.doFilter(req3, resp3, new MockFilterChain());
    assertEquals(401, resp3.getStatus());
  }
}
