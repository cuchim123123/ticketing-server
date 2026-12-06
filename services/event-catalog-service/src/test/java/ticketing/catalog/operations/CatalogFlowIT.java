package ticketing.catalog.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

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
import ticketing.catalog.bootstrap.EventCatalogApplication;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = EventCatalogApplication.class,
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
final class CatalogFlowIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @DynamicPropertySource
  static void registerPublicKeyOnly(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    String pubBase64 = Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded());
    registry.add(
        "ticketing.security.public-key-pem",
        () -> "-----BEGIN PUBLIC KEY-----\n" + pubBase64 + "\n-----END PUBLIC KEY-----");
  }

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void managesVenuesEventsPerformancesCategoriesWithRs256OverlapAndPolicyEnforcement()
      throws Exception {
    String customerToken = signRs256Token(UUID.randomUUID(), List.of("CUSTOMER"));
    String adminToken = signRs256Token(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"));

    ResponseEntity<String> forbidden =
        restTemplate.exchange(
            "/api/v1/admin/venues",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "name", "Forbidden Arena",
                    "address", "1 Main St",
                    "timezone", "Asia/Ho_Chi_Minh"),
                customerToken),
            String.class);
    assertEquals(HttpStatus.FORBIDDEN, forbidden.getStatusCode());

    ResponseEntity<JsonNode> venueResp =
        restTemplate.exchange(
            "/api/v1/admin/venues",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "name", "Saigon Dome",
                    "address", "District 1, HCMC",
                    "timezone", "Asia/Ho_Chi_Minh"),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, venueResp.getStatusCode());
    String venueId = venueResp.getBody().get("venueId").asText();
    assertFalse(venueId.isBlank());

    ResponseEntity<JsonNode> eventResp =
        restTemplate.exchange(
            "/api/v1/admin/events",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "slug", "saigon-rock-2026",
                    "title", "Saigon Rock 2026",
                    "description", "Annual General Admission rock festival"),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, eventResp.getStatusCode());
    String eventId = eventResp.getBody().get("eventId").asText();

    ResponseEntity<String> duplicateEvent =
        restTemplate.exchange(
            "/api/v1/admin/events",
            HttpMethod.POST,
            jsonEntity(
                Map.of("slug", "saigon-rock-2026", "title", "Duplicate", "description", ""),
                adminToken),
            String.class);
    assertEquals(HttpStatus.CONFLICT, duplicateEvent.getStatusCode());

    ResponseEntity<String> invalidPolicy =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/performances",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "venueId", venueId,
                    "startsAt", "2026-12-20T12:00:00Z",
                    "endsAt", "2026-12-20T15:00:00Z",
                    "checkInOpensAt", "2026-12-20T10:00:00Z",
                    "checkInClosesAt", "2026-12-20T14:00:00Z",
                    "cancellationEnabled", true,
                    "cancellationDeadline", "2026-12-20T10:00:00Z"),
                adminToken),
            String.class);
    assertEquals(HttpStatus.BAD_REQUEST, invalidPolicy.getStatusCode());

    ResponseEntity<JsonNode> perf1 =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/performances",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "venueId", venueId,
                    "startsAt", "2026-12-20T12:00:00Z",
                    "endsAt", "2026-12-20T15:00:00Z",
                    "checkInOpensAt", "2026-12-20T10:00:00Z",
                    "checkInClosesAt", "2026-12-20T14:00:00Z",
                    "cancellationEnabled", true,
                    "cancellationDeadline", "2026-12-20T08:00:00Z"),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, perf1.getStatusCode());
    String perfId = perf1.getBody().get("performanceId").asText();
    assertEquals("2026-12-20T12:00:00Z", perf1.getBody().get("lastSellableAt").asText());

    ResponseEntity<String> overlapping =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/performances",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "venueId", venueId,
                    "startsAt", "2026-12-20T14:00:00Z",
                    "endsAt", "2026-12-20T17:00:00Z",
                    "checkInOpensAt", "2026-12-20T13:00:00Z",
                    "checkInClosesAt", "2026-12-20T16:00:00Z",
                    "cancellationEnabled", false),
                adminToken),
            String.class);
    assertEquals(HttpStatus.CONFLICT, overlapping.getStatusCode());

    ResponseEntity<JsonNode> backToBack =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/performances",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "venueId", venueId,
                    "startsAt", "2026-12-20T15:00:00Z",
                    "endsAt", "2026-12-20T18:00:00Z",
                    "checkInOpensAt", "2026-12-20T14:00:00Z",
                    "checkInClosesAt", "2026-12-20T17:00:00Z",
                    "cancellationEnabled", false),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, backToBack.getStatusCode());

    ResponseEntity<JsonNode> catResp =
        restTemplate.exchange(
            "/api/v1/admin/performances/" + perfId + "/ticket-categories",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "code", "GA-FLOOR",
                    "name", "General Admission Floor",
                    "configuredCapacity", 5000),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, catResp.getStatusCode());
    String categoryId = catResp.getBody().get("categoryId").asText();

    ResponseEntity<JsonNode> amendedCat =
        restTemplate.exchange(
            "/api/v1/admin/ticket-categories/" + categoryId,
            HttpMethod.PATCH,
            jsonEntity(Map.of("configuredCapacity", 6000), adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, amendedCat.getStatusCode());
    assertEquals(6000, amendedCat.getBody().get("configuredCapacity").asInt());

    // Public unauthenticated caller MUST NOT see DRAFT performance (ISS-014)
    ResponseEntity<String> publicDraftPerf =
        restTemplate.getForEntity("/api/v1/performances/" + perfId, String.class);
    assertEquals(HttpStatus.NOT_FOUND, publicDraftPerf.getStatusCode());

    // Organizer admin CAN inspect DRAFT performance & its categories
    HttpHeaders adminReadHeaders = new HttpHeaders();
    adminReadHeaders.setBearerAuth(adminToken);
    ResponseEntity<JsonNode> adminPerf =
        restTemplate.exchange(
            "/api/v1/performances/" + perfId,
            HttpMethod.GET,
            new HttpEntity<>(adminReadHeaders),
            JsonNode.class);
    assertEquals(HttpStatus.OK, adminPerf.getStatusCode());
    JsonNode categories = adminPerf.getBody().get("performance").get("categories");
    assertEquals(1, categories.size());
    assertEquals("GA-FLOOR", categories.get(0).get("code").asText());
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    if (token != null) {
      headers.setBearerAuth(token);
    }
    return new HttpEntity<>(body, headers);
  }

  private String signRs256Token(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header =
        encoder.encodeToString(
            "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"test-k1\"}"
                .getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("ev", 1);
    claims.put("iat", Instant.now().getEpochSecond());
    claims.put("nbf", Instant.now().getEpochSecond());
    claims.put("exp", Instant.now().plusSeconds(3600).getEpochSecond());
    String payload = encoder.encodeToString(objectMapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(TEST_KEY_PAIR.getPrivate());
    sig.update(signingInput.getBytes(StandardCharsets.UTF_8));
    return signingInput + "." + encoder.encodeToString(sig.sign());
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
}
