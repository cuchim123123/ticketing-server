package ticketing.paymentegress.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import ticketing.paymentegress.bootstrap.PaymentEgressGatewayApplication;

@SpringBootTest(
    classes = PaymentEgressGatewayApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "ticketing.egress.allowed-hosts=127.0.0.1,api.stripe.com",
      "ticketing.egress.provider-allowed-hosts.stripe[0]=127.0.0.1",
      "ticketing.egress.provider-allowed-hosts.stripe[1]=api.stripe.com",
      "ticketing.egress.internal-auth-token=test-internal-egress-secret",
      "ticketing.egress.allow-insecure-local-for-tests=true",
      "ticketing.egress.default-timeout-ms=3000",
      "ticketing.egress.max-timeout-ms=5000"
    })
final class PaymentEgressGatewayIT {
  private static final HttpServer MOCK_PROVIDER = startMockProvider();

  @Autowired private TestRestTemplate restTemplate;

  @AfterAll
  static void stopServer() {
    MOCK_PROVIDER.stop(0);
  }

  @Test
  void enforcesAuthHostAllowlistProviderBindingSsrfGuardsAndForwardsAllowedRequests() {
    // 0. Unauthenticated request MUST fail closed with 401!
    ResponseEntity<String> unauthResp =
        restTemplate.postForEntity(
            "/api/v1/internal/egress/forward",
            Map.of(
                "providerCode", "stripe",
                "method", "GET",
                "targetUrl", "https://api.stripe.com/v1/payment_intents"),
            String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, unauthResp.getStatusCode());

    org.springframework.http.HttpHeaders authHeaders = new org.springframework.http.HttpHeaders();
    authHeaders.set("X-Internal-Egress-Token", "test-internal-egress-secret");
    authHeaders.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

    // 1. Metadata SSRF target is blocked with 403
    ResponseEntity<String> ssrfResp =
        restTemplate.postForEntity(
            "/api/v1/internal/egress/forward",
            new org.springframework.http.HttpEntity<>(
                Map.of(
                    "providerCode", "stripe",
                    "method", "GET",
                    "targetUrl", "https://169.254.169.254/latest/meta-data/"),
                authHeaders),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, ssrfResp.getStatusCode());

    // 2. Unlisted external host & unbound providerCode are blocked with 403
    ResponseEntity<String> unlistedResp =
        restTemplate.postForEntity(
            "/api/v1/internal/egress/forward",
            new org.springframework.http.HttpEntity<>(
                Map.of(
                    "providerCode", "stripe",
                    "method", "GET",
                    "targetUrl", "https://evil.example.com/steal"),
                authHeaders),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, unlistedResp.getStatusCode());

    String targetUrl =
        "http://127.0.0.1:" + MOCK_PROVIDER.getAddress().getPort() + "/v1/payment_intents";
    ResponseEntity<String> wrongProviderResp =
        restTemplate.postForEntity(
            "/api/v1/internal/egress/forward",
            new org.springframework.http.HttpEntity<>(
                Map.of("providerCode", "other-provider", "method", "POST", "targetUrl", targetUrl),
                authHeaders),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, wrongProviderResp.getStatusCode());

    // 3. Allowlisted test target succeeds
    ResponseEntity<JsonNode> okResp =
        restTemplate.postForEntity(
            "/api/v1/internal/egress/forward",
            new org.springframework.http.HttpEntity<>(
                Map.of(
                    "providerCode", "stripe",
                    "method", "POST",
                    "targetUrl", targetUrl,
                    "headers", Map.of("Idempotency-Key", "idem-1"),
                    "body", "amount=1000&currency=usd"),
                authHeaders),
            JsonNode.class);
    assertEquals(HttpStatus.OK, okResp.getStatusCode());
    assertEquals(200, okResp.getBody().get("statusCode").asInt());
    assertTrue(okResp.getBody().get("body").asText().contains("pi_test_1"));
  }

  private static HttpServer startMockProvider() {
    try {
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/v1/payment_intents",
          exchange -> {
            byte[] resp = "{\"id\":\"pi_test_1\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
          });
      server.start();
      return server;
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }
}
