package ticketing.apigateway.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import ticketing.apigateway.bootstrap.ApiGatewayApplication;

@SpringBootTest(
    classes = ApiGatewayApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "ticketing.gateway.rate-limit-per-minute=100"
    })
final class ApiGatewayIT {
  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();
  private static final AtomicReference<String> LAST_FORGED_HEADER = new AtomicReference<>();
  private static final AtomicReference<String> LAST_RAW_BODY = new AtomicReference<>();
  private static final HttpServer MOCK_UPSTREAM = startMockUpstream();

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @DynamicPropertySource
  static void registerProps(DynamicPropertyRegistry registry) {
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    String baseUrl = "http://127.0.0.1:" + MOCK_UPSTREAM.getAddress().getPort();
    registry.add("ticketing.gateway.jwt-public-key-pem", () -> pem);
    registry.add("ticketing.gateway.upstreams.identity", () -> baseUrl);
    registry.add("ticketing.gateway.upstreams.payment", () -> baseUrl);
    registry.add("ticketing.gateway.upstreams.inventory", () -> baseUrl);
  }

  @AfterAll
  static void stopServer() {
    MOCK_UPSTREAM.stop(0);
  }

  @Test
  void blocksInternalRoutesStripsForgedHeadersVerifiesRs256AndPreservesRawWebhookBody()
      throws Exception {
    // 1. Internal routes & encoded traversal variants are blocked at the public edge (ISS-021)
    ResponseEntity<String> internalResp =
        restTemplate.getForEntity("/api/v1/internal/authorization-leases", String.class);
    assertEquals(HttpStatus.FORBIDDEN, internalResp.getStatusCode());

    ResponseEntity<String> encodedInternal =
        restTemplate.getForEntity(
            java.net.URI.create(
                "http://127.0.0.1:"
                    + restTemplate
                        .getRootUri()
                        .substring(restTemplate.getRootUri().lastIndexOf(':') + 1)
                    + "/api/v1/%69nternal/authorization-leases"),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, encodedInternal.getStatusCode());

    // Admin admission snapshot MUST require authentication (never bypassed as public snapshot!)
    ResponseEntity<String> adminSnapUnauth =
        restTemplate.getForEntity("/api/v1/admin/admission/room-1/snapshot", String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, adminSnapUnauth.getStatusCode());

    // 2. Authenticated route without token or with duplicate Authorization headers returns 401
    ResponseEntity<String> unauthResp = restTemplate.getForEntity("/api/v1/users/me", String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, unauthResp.getStatusCode());

    HttpHeaders dupAuthHeaders = new HttpHeaders();
    dupAuthHeaders.add(
        "Authorization", "Bearer " + signToken(UUID.randomUUID(), List.of("CUSTOMER")));
    dupAuthHeaders.add("Authorization", "Bearer second-smuggled-token");
    ResponseEntity<String> dupAuthResp =
        restTemplate.exchange(
            "/api/v1/users/me", HttpMethod.GET, new HttpEntity<>(dupAuthHeaders), String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupAuthResp.getStatusCode());

    // 3. Valid RS256 token forwards cleanly and strips forged X-User-Id header
    HttpHeaders headers = new HttpHeaders();
    headers.setBearerAuth(signToken(UUID.randomUUID(), List.of("CUSTOMER")));
    headers.set("X-User-Id", "forged-admin");
    ResponseEntity<String> okResp =
        restTemplate.exchange(
            "/api/v1/users/me", HttpMethod.GET, new HttpEntity<>(headers), String.class);
    assertEquals(HttpStatus.OK, okResp.getStatusCode());
    assertNull(LAST_FORGED_HEADER.get());
    assertEquals("no-store", okResp.getHeaders().getCacheControl());

    // 4. Provider webhook passes raw bytes verbatim without requiring bearer JWT
    String rawSignedJson = "{\"id\":\"evt_123\",\"type\":\"payment_intent.succeeded\"}";
    HttpHeaders whHeaders = new HttpHeaders();
    whHeaders.set("Stripe-Signature", "t=123,v1=abc");
    ResponseEntity<String> whResp =
        restTemplate.exchange(
            "/api/v1/webhooks/payments/stripe",
            HttpMethod.POST,
            new HttpEntity<>(rawSignedJson, whHeaders),
            String.class);
    assertEquals(HttpStatus.OK, whResp.getStatusCode());
    assertEquals(rawSignedJson, LAST_RAW_BODY.get());
    assertTrue(whResp.getHeaders().containsKey("X-Content-Type-Options"));
  }

  private String signToken(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header =
        encoder.encodeToString(
            "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"k1\"}".getBytes(StandardCharsets.UTF_8));
    Instant now = Instant.now();
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(300).getEpochSecond());
    String payload = encoder.encodeToString(objectMapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature signer = Signature.getInstance("SHA256withRSA");
    signer.initSign(TEST_KEY_PAIR.getPrivate());
    signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
    return signingInput + "." + encoder.encodeToString(signer.sign());
  }

  private static KeyPair generateRsaKeyPair() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
      gen.initialize(2048);
      return gen.generateKeyPair();
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }

  private static HttpServer startMockUpstream() {
    try {
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/",
          exchange -> {
            LAST_FORGED_HEADER.set(exchange.getRequestHeaders().getFirst("X-User-Id"));
            byte[] reqBytes = exchange.getRequestBody().readAllBytes();
            LAST_RAW_BODY.set(new String(reqBytes, StandardCharsets.UTF_8));
            byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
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
