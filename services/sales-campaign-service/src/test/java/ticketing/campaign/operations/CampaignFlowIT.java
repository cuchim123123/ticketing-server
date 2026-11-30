package ticketing.campaign.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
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
import ticketing.campaign.bootstrap.SalesCampaignApplication;

@SpringBootTest(
    classes = SalesCampaignApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "spring.datasource.url=jdbc:h2:mem:campaign_it;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;INIT=RUNSCRIPT"
          + " FROM 'classpath:h2-init-campaign.sql'",
      "spring.datasource.driver-class-name=org.h2.Driver",
      "spring.datasource.username=sa",
      "spring.datasource.password=",
      "spring.flyway.enabled=false",
      "spring.jpa.hibernate.ddl-auto=validate",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.signing-secret=test-signing-secret-must-be-at-least-32-bytes-long"
    })
@AutoConfigureObservability
final class CampaignFlowIT {
  private static final String SIGNING_SECRET = "test-signing-secret-must-be-at-least-32-bytes-long";

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;

  @Test
  void managesGenericCampaignsOffersAndServerSideVisibilityWithoutLeakingGroupIds()
      throws Exception {
    UUID eventId = UUID.randomUUID();
    UUID vipGroup = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();

    String adminToken = signToken(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"), List.of());
    String eligibleCustomer =
        signToken(UUID.randomUUID(), List.of("CUSTOMER"), List.of(vipGroup.toString()));
    String outsiderCustomer = signToken(UUID.randomUUID(), List.of("CUSTOMER"), List.of());

    // Create restricted controlled-admission campaign
    ResponseEntity<JsonNode> created =
        restTemplate.exchange(
            "/api/v1/admin/events/" + eventId + "/campaigns",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "name", "Fan Club Priority Access",
                    "visibility", "RESTRICTED",
                    "eligibleCustomerGroupIds", List.of(vipGroup.toString()),
                    "startsAt", "2026-12-10T10:00:00Z",
                    "endsAt", "2026-12-12T10:00:00Z",
                    "admissionMode", "CONTROLLED",
                    "queueOrderPolicy", "RANDOMIZED_PREQUEUE_THEN_FIFO",
                    "prequeueOpensAt", "2026-12-10T09:30:00Z",
                    "permitTtlSeconds", 120,
                    "customerLimit", 2),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, created.getStatusCode());
    String campaignId = created.getBody().get("campaign").get("campaignId").asText();

    // Configure DEDICATED offer
    ResponseEntity<JsonNode> offerResp =
        restTemplate.exchange(
            "/api/v1/admin/campaigns/" + campaignId + "/offers",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "performanceId",
                    perfId.toString(),
                    "categoryId",
                    catId.toString(),
                    "priceAmount",
                    1200000L,
                    "currency",
                    "VND",
                    "inventorySourceType",
                    "DEDICATED",
                    "requestedAllocationQuantity",
                    1000,
                    "quantityCap",
                    800),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, offerResp.getStatusCode());

    // Outsider cannot see restricted campaign (returns 404)
    ResponseEntity<String> outsiderGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(outsiderCustomer),
            String.class);
    assertEquals(HttpStatus.NOT_FOUND, outsiderGet.getStatusCode());

    // Eligible customer sees campaign, but private group IDs are redacted (null)
    ResponseEntity<JsonNode> eligibleGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(eligibleCustomer),
            JsonNode.class);
    assertEquals(HttpStatus.OK, eligibleGet.getStatusCode());
    assertTrue(eligibleGet.getBody().get("campaign").get("eligibleCustomerGroupIds").isNull());
    assertEquals(1, eligibleGet.getBody().get("campaign").get("offers").size());

    // Admin sees full campaign including eligibleCustomerGroupIds
    ResponseEntity<JsonNode> adminGet =
        restTemplate.exchange(
            "/api/v1/campaigns/" + campaignId,
            HttpMethod.GET,
            authOnly(adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, adminGet.getStatusCode());
    assertEquals(1, adminGet.getBody().get("campaign").get("eligibleCustomerGroupIds").size());
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    if (token != null) {
      headers.setBearerAuth(token);
    }
    return new HttpEntity<>(body, headers);
  }

  private HttpEntity<Void> authOnly(String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setBearerAuth(token);
    return new HttpEntity<>(headers);
  }

  private String signToken(UUID userId, List<String> roles, List<String> groups) throws Exception {
    Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
    String header =
        encoder.encodeToString(
            "{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("groups", groups);
    claims.put("iat", Instant.now().getEpochSecond());
    claims.put("exp", Instant.now().plusSeconds(3600).getEpochSecond());
    String payload = encoder.encodeToString(objectMapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(SIGNING_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
    String sig = encoder.encodeToString(mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));
    return signingInput + "." + sig;
  }
}
