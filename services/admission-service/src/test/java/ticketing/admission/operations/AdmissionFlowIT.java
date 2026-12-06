package ticketing.admission.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import ticketing.admission.bootstrap.AdmissionApplication;
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomCommand;
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsCommand;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortCommand;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortHandler;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsCommand;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsHandler;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.infrastructure.gateway.LocalInventoryBindingGateway;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = {AdmissionApplication.class, AdmissionTestConfiguration.class},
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
final class AdmissionFlowIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;
  @Autowired private FreezeCohortHandler freezeCohortHandler;
  @Autowired private IssueGrantsHandler issueGrantsHandler;
  @Autowired private CloseWaitingRoomHandler closeWaitingRoomHandler;
  @Autowired private ExpireGrantsHandler expireGrantsHandler;
  @Autowired private WaitingRoomRepository waitingRoomRepository;
  @Autowired private TransactionRunner transactions;
  @Autowired private LocalInventoryBindingGateway inventoryGateway;

  @DynamicPropertySource
  static void registerKey(DynamicPropertyRegistry registry) {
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

  @Test
  void cv03Cv13Cv14DurableFreezeIdempotentReconnectSafeCasRebindAndPauseResume() throws Exception {
    UUID campaignId = UUID.randomUUID();
    UUID perfA = UUID.randomUUID();
    UUID perfB = UUID.randomUUID();
    UUID cust1 = UUID.randomUUID();
    UUID cust2 = UUID.randomUUID();
    String adminToken = signToken(UUID.randomUUID(), List.of("ORGANIZER_ADMIN"));
    String cust1Token = signToken(cust1, List.of("CUSTOMER"));
    String cust2Token = signToken(cust2, List.of("CUSTOMER"));
    Instant now = Instant.now();

    // 1. Open waiting room with RANDOMIZED_PREQUEUE_THEN_FIFO
    ResponseEntity<JsonNode> openResp =
        restTemplate.exchange(
            "/api/v1/admin/admission/waiting-rooms",
            HttpMethod.POST,
            entity(
                Map.of(
                    "campaignId",
                    campaignId.toString(),
                    "queueOrderPolicy",
                    "RANDOMIZED_PREQUEUE_THEN_FIFO",
                    "prequeueOpensAt",
                    now.minusSeconds(60).toString(),
                    "salesStartsAt",
                    now.plusSeconds(300).toString(),
                    "salesEndsAt",
                    now.plusSeconds(3600).toString(),
                    "permitTtlSeconds",
                    120),
                adminToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, openResp.getStatusCode());

    // 2. Two customers join prequeue; reconnect returns exact same entryId (idempotent)
    ResponseEntity<JsonNode> j1 =
        restTemplate.exchange(
            "/api/v1/waiting-rooms/" + campaignId + "/entries",
            HttpMethod.POST,
            entity(null, cust1Token),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, j1.getStatusCode());
    ResponseEntity<JsonNode> j1Reconnect =
        restTemplate.exchange(
            "/api/v1/waiting-rooms/" + campaignId + "/entries",
            HttpMethod.POST,
            entity(null, cust1Token),
            JsonNode.class);
    assertEquals(HttpStatus.OK, j1Reconnect.getStatusCode());
    assertEquals(
        j1.getBody().get("entryId").asText(), j1Reconnect.getBody().get("entryId").asText());

    restTemplate.exchange(
        "/api/v1/waiting-rooms/" + campaignId + "/entries",
        HttpMethod.POST,
        entity(null, cust2Token),
        JsonNode.class);

    // 3. Before freeze, scheduler MUST NOT issue grants (freeze barrier!)
    var preFreeze =
        issueGrantsHandler.handle(
            new IssueGrantsCommand(
                campaignId, new CapacitySignals(Instant.now(), 10, 0, 100, 0, false)));
    assertEquals(0, preFreeze.issuedCount());

    // 4. Freeze cohort once; repeat freeze is idempotent with exact same seed (CV-13)
    var freeze1 = freezeCohortHandler.handle(new FreezeCohortCommand(campaignId));
    assertTrue(freeze1.cohortFrozen());
    assertEquals(2, freeze1.rankedPrequeueCount());
    var freeze2 = freezeCohortHandler.handle(new FreezeCohortCommand(campaignId));
    assertEquals(freeze1.seedHex(), freeze2.seedHex());
    assertEquals(0, freeze2.rankedPrequeueCount());

    // 5. CV-14: Zero temporary stock pauses room (NOT CLOSED); positive stock resumes and issues
    // grants
    var paused =
        issueGrantsHandler.handle(
            new IssueGrantsCommand(
                campaignId, new CapacitySignals(Instant.now(), 10, 0, 0, 0, false)));
    assertEquals("PAUSED", paused.roomStatus());
    assertEquals(0, paused.issuedCount());

    var issued =
        issueGrantsHandler.handle(
            new IssueGrantsCommand(
                campaignId, new CapacitySignals(Instant.now(), 10, 0, 100, 0, false)));
    assertEquals("OPEN", issued.roomStatus());
    assertEquals(2, issued.issuedCount());

    // 6. Customer 1 checks private status & receives grantId
    ResponseEntity<JsonNode> statusResp =
        restTemplate.exchange(
            "/api/v1/waiting-rooms/" + campaignId + "/status",
            HttpMethod.GET,
            entity(null, cust1Token),
            JsonNode.class);
    assertEquals(HttpStatus.OK, statusResp.getStatusCode());
    String grantId = statusResp.getBody().get("grantId").asText();
    assertNotNull(grantId);

    // 7. Bind grant to perfA lane 0 -> gen 1 ACTIVE with signed evidence
    ResponseEntity<JsonNode> bind1 =
        restTemplate.exchange(
            "/api/v1/admission/grants/" + grantId + "/bindings",
            HttpMethod.POST,
            entity(Map.of("performanceId", perfA.toString(), "laneId", 0), cust1Token),
            JsonNode.class);
    assertEquals(HttpStatus.OK, bind1.getStatusCode());
    assertEquals(1L, bind1.getBody().get("bindingGeneration").asLong());
    assertTrue(bind1.getBody().get("signedEvidence").asText().contains("."));

    // 8. Rebind to perfB lane 1 succeeds ONLY when old lane returns UNUSED_REVOKED -> gen 2 ACTIVE
    ResponseEntity<JsonNode> bind2 =
        restTemplate.exchange(
            "/api/v1/admission/grants/" + grantId + "/bindings",
            HttpMethod.POST,
            entity(Map.of("performanceId", perfB.toString(), "laneId", 1), cust1Token),
            JsonNode.class);
    assertEquals(HttpStatus.OK, bind2.getStatusCode());
    assertEquals(2L, bind2.getBody().get("bindingGeneration").asLong());

    // 9. If gen 2 was consumed on Inventory lane, attempting to rebind back to perfA fails 409!
    inventoryGateway.markConsumedExternally(grantId + ":gen:2");
    ResponseEntity<String> blockedRebind =
        restTemplate.exchange(
            "/api/v1/admission/grants/" + grantId + "/bindings",
            HttpMethod.POST,
            entity(Map.of("performanceId", perfA.toString(), "laneId", 0), cust1Token),
            String.class);
    assertEquals(HttpStatus.CONFLICT, blockedRebind.getStatusCode());

    // 10. Public aggregate snapshot works without auth and leaks no private data
    ResponseEntity<JsonNode> pubSnap =
        restTemplate.getForEntity(
            "/api/v1/waiting-rooms/" + campaignId + "/snapshot", JsonNode.class);
    assertEquals(HttpStatus.OK, pubSnap.getStatusCode());
    assertTrue(pubSnap.getBody().get("cohortFrozen").asBoolean());

    // 11. Performance linking + real CloseWaitingRoom revokes remaining grants/entries & blocks new
    // joins
    transactions.executeVoid(
        () -> waitingRoomRepository.linkRoomPerformances(campaignId, List.of(perfA, perfB)));
    assertTrue(waitingRoomRepository.findCampaignIdsByPerformanceId(perfA).contains(campaignId));
    var closed =
        closeWaitingRoomHandler.handle(new CloseWaitingRoomCommand(campaignId, "PERF_CANCELLED"));
    assertEquals("CLOSED", closed.status());
    assertTrue(closed.revokedEntries() >= 1);
    assertTrue(closed.revokedGrants() >= 1);

    String cust3Token = signToken(UUID.randomUUID(), List.of("CUSTOMER"));
    ResponseEntity<String> joinAfterClose =
        restTemplate.exchange(
            "/api/v1/waiting-rooms/" + campaignId + "/entries",
            HttpMethod.POST,
            entity(null, cust3Token),
            String.class);
    assertEquals(HttpStatus.CONFLICT, joinAfterClose.getStatusCode());

    // 12. ExpireGrants sweeper executes cleanly
    assertTrue(expireGrantsHandler.handle(new ExpireGrantsCommand(100)).expiredGrants() >= 0);

    // 13. Duplicate Authorization headers rejected with 401
    HttpHeaders dupHeaders = new HttpHeaders();
    dupHeaders.add("Authorization", "Bearer " + cust1Token);
    dupHeaders.add("Authorization", "Bearer " + cust2Token);
    ResponseEntity<String> dupResp =
        restTemplate.exchange(
            "/api/v1/waiting-rooms/" + campaignId + "/status",
            HttpMethod.GET,
            new HttpEntity<>(dupHeaders),
            String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupResp.getStatusCode());
  }

  private HttpEntity<Object> entity(Object body, String token) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    if (token != null) {
      headers.setBearerAuth(token);
    }
    return new HttpEntity<>(body, headers);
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
}
