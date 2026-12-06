package ticketing.payment.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ticketing.payment.bootstrap.PaymentIntegrationApplication;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = PaymentIntegrationApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "spring.flyway.enabled=true",
      "spring.jpa.hibernate.ddl-auto=validate",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.audience=ticketing-api"
    })
@AutoConfigureObservability
final class PaymentIntegrationIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @DynamicPropertySource
  static void registerPublicKey(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    registry.add("ticketing.security.public-key-pem", () -> pem);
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

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void servesProviderNeutralCapabilitiesTombstoneClosureAndRejectsUnconfiguredProviderWebhooks()
      throws Exception {
    // 1. Default deployment starts with ZERO fabricated providers
    ResponseEntity<JsonNode> providersResp =
        restTemplate.getForEntity("/api/v1/payment-providers", JsonNode.class);
    assertEquals(HttpStatus.OK, providersResp.getStatusCode());
    assertEquals(0, providersResp.getBody().get("providers").size());

    // 2. Webhook for unconfigured provider returns 501 (never fabricates payment success)
    ResponseEntity<String> webhookResp =
        restTemplate.postForEntity(
            "/api/v1/webhooks/payments/stripe",
            new HttpEntity<>(Map.of("rawPayload", "{}"), jsonHeaders(null)),
            String.class);
    assertEquals(HttpStatus.NOT_IMPLEMENTED, webhookResp.getStatusCode());

    // 3. Idempotent absent-session initiation gate closure writes tombstone -> safeForUnpaidRelease
    String internalToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));
    UUID bookingId = UUID.randomUUID();
    ResponseEntity<JsonNode> firstClose =
        restTemplate.exchange(
            "/api/v1/internal/payment-sessions/" + bookingId + "/close-initiation-gate",
            HttpMethod.POST,
            new HttpEntity<>(Map.of("reason", "HOLD_EXPIRED"), jsonHeaders(internalToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, firstClose.getStatusCode());
    assertFalse(firstClose.getBody().get("sessionExisted").asBoolean());
    assertTrue(firstClose.getBody().get("safeForUnpaidRelease").asBoolean());

    // Repeat close is idempotent and returns same tombstone
    ResponseEntity<JsonNode> secondClose =
        restTemplate.exchange(
            "/api/v1/internal/payment-sessions/" + bookingId + "/close-initiation-gate",
            HttpMethod.POST,
            new HttpEntity<>(Map.of("reason", "HOLD_EXPIRED"), jsonHeaders(internalToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, secondClose.getStatusCode());
    assertEquals(
        firstClose.getBody().get("closedAt").asText(),
        secondClose.getBody().get("closedAt").asText());

    // 4. Admin resolutions endpoint enforces ORGANIZER_ADMIN role
    String adminToken = signToken(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"));
    ResponseEntity<JsonNode> resolutions =
        restTemplate.exchange(
            "/api/v1/admin/payment-resolutions",
            HttpMethod.GET,
            new HttpEntity<>(jsonHeaders(adminToken)),
            JsonNode.class);
    assertEquals(HttpStatus.OK, resolutions.getStatusCode());
    assertEquals(0, resolutions.getBody().get("resolutions").size());
  }

  private HttpHeaders jsonHeaders(String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    if (token != null) {
      headers.setBearerAuth(token);
    }
    return headers;
  }

  private String signToken(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header =
        encoder.encodeToString(
            "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"test-kid\"}"
                .getBytes(StandardCharsets.UTF_8));
    Instant now = Instant.now();
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(3600).getEpochSecond());
    String payload = encoder.encodeToString(objectMapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature signer = Signature.getInstance("SHA256withRSA");
    signer.initSign(TEST_KEY_PAIR.getPrivate());
    signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
    String sig = encoder.encodeToString(signer.sign());
    return signingInput + "." + sig;
  }
}
