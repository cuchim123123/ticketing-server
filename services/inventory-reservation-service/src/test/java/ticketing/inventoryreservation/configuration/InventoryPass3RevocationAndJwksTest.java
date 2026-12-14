package ticketing.inventoryreservation.configuration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class InventoryPass3RevocationAndJwksTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void aud23RevocationTrackerEnforcesSuspensionEligibilityVersionAndGroupRemoval() {
    Instant now = Instant.parse("2027-01-10T10:00:00Z");
    IdentityRevocationTracker tracker = new IdentityRevocationTracker(MAPPER);
    UUID userId = UUID.randomUUID();
    UUID vipGroup = UUID.randomUUID();
    UUID fanGroup = UUID.randomUUID();

    assertFalse(tracker.isUserRevoked(userId, 1L, now));
    assertEquals(
        Set.of(vipGroup.toString(), fanGroup.toString()),
        tracker.filterActiveGroups(userId, Set.of(vipGroup.toString(), fanGroup.toString()), now));

    // CustomerGroupArchived immediately filters archived group from claims
    tracker.applyEventJson(
        "{\"eventType\":\"CustomerGroupArchived\",\"groupId\":\"" + vipGroup + "\"}", now);
    assertEquals(
        Set.of(fanGroup.toString()),
        tracker.filterActiveGroups(userId, Set.of(vipGroup.toString(), fanGroup.toString()), now));

    // CustomerGroupMembershipChanged REMOVED filters group + bumps min eligibilityVersion
    tracker.applyEventJson(
        "{\"eventType\":\"CustomerGroupMembershipChanged\",\"customerId\":\""
            + userId
            + "\",\"groupId\":\""
            + fanGroup
            + "\",\"action\":\"REMOVED\",\"eligibilityVersion\":3}",
        now);
    assertTrue(
        tracker
            .filterActiveGroups(userId, Set.of(vipGroup.toString(), fanGroup.toString()), now)
            .isEmpty());
    assertTrue(tracker.isUserRevoked(userId, 2L, now));
    assertFalse(tracker.isUserRevoked(userId, 3L, now));

    // UserSuspended immediately revokes even matching eligibilityVersion tokens
    tracker.applyEventJson(
        "{\"eventType\":\"UserSuspended\",\"userId\":\""
            + userId
            + "\",\"status\":\"SUSPENDED\",\"eligibilityVersion\":4}",
        now);
    assertTrue(tracker.isUserRevoked(userId, 4L, now));
  }

  @Test
  void aud27ColdStartJwksFailureRecoversWithin250MsWithout15SecondLockout() throws Exception {
    KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    KeyPair kp = gen.generateKeyPair();
    RSAPublicKey pub = (RSAPublicKey) kp.getPublic();
    String jwksBody =
        "{\"keys\":[{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"k-cold\",\"n\":\""
            + encodeUnsigned(pub.getModulus())
            + "\",\"e\":\""
            + encodeUnsigned(pub.getPublicExponent())
            + "\"}]}";

    AtomicInteger attempts = new AtomicInteger();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/.well-known/jwks.json",
        ex -> {
          if (attempts.incrementAndGet() == 1) {
            ex.sendResponseHeaders(503, -1);
            ex.close();
            return;
          }
          byte[] bytes = jwksBody.getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, bytes.length);
          ex.getResponseBody().write(bytes);
          ex.close();
        });
    server.start();
    try {
      String jwksUri =
          "http://127.0.0.1:" + server.getAddress().getPort() + "/.well-known/jwks.json";
      RsaJwtVerifier verifier =
          new RsaJwtVerifier("ticketing-identity-service", "ticketing-api", "", jwksUri, MAPPER);

      Instant t0 = Instant.parse("2027-01-10T10:00:00Z");
      String jwt = sign(kp, "k-cold", UUID.randomUUID(), t0);

      // First call hits 503 during cold start -> empty
      assertTrue(verifier.verify(jwt, t0).isEmpty());
      // Within 100ms cooldown -> still coalesced (no second fetch yet)
      assertTrue(verifier.verify(jwt, t0.plusMillis(100)).isEmpty());
      assertEquals(1, attempts.get());
      // At +300ms (> 250ms cold-start retry cooldown, far below 15s!) -> retries and succeeds!
      assertTrue(verifier.verify(jwt, t0.plusMillis(300)).isPresent());
      assertEquals(2, attempts.get());
    } finally {
      server.stop(0);
    }
  }

  private static String sign(KeyPair kp, String kid, UUID sub, Instant now) throws Exception {
    Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
    String header =
        enc.encodeToString(
            ("{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}")
                .getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", sub.toString());
    claims.put("roles", List.of("CUSTOMER"));
    claims.put("ev", 2L);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(300).getEpochSecond());
    String payload = enc.encodeToString(MAPPER.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(kp.getPrivate());
    sig.update(signingInput.getBytes(StandardCharsets.UTF_8));
    return signingInput + "." + enc.encodeToString(sig.sign());
  }

  private static String encodeUnsigned(BigInteger value) {
    byte[] raw = value.toByteArray();
    byte[] unsigned =
        (raw.length > 1 && raw[0] == 0) ? Arrays.copyOfRange(raw, 1, raw.length) : raw;
    return Base64.getUrlEncoder().withoutPadding().encodeToString(unsigned);
  }
}
