package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import ticketing.inventoryreservation.configuration.RsaJwtVerifier;

final class RsaJwtVerifierHardeningTest {
  private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();

  @Test
  void coalescesUnknownKidFloodAndEvictsRemovedKeyAfterFullSnapshotRefresh() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    KeyPair kp1 = generateRsa();
    KeyPair kp2 = generateRsa();

    AtomicInteger jwksFetches = new AtomicInteger();
    AtomicReference<String> currentJwksJson = new AtomicReference<>(jwksJson("k1", kp1));

    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/.well-known/jwks.json",
        exchange -> {
          jwksFetches.incrementAndGet();
          byte[] body = currentJwksJson.get().getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    server.start();
    try {
      String jwksUri =
          "http://127.0.0.1:" + server.getAddress().getPort() + "/.well-known/jwks.json";
      RsaJwtVerifier verifier =
          new RsaJwtVerifier("ticketing-identity-service", "ticketing-api", null, jwksUri, mapper);

      Instant t0 = Instant.parse("2026-12-06T03:00:00Z");
      UUID userId = UUID.randomUUID();

      // 1. Valid k1 token with RFC 7519 array audience succeeds (1 fetch)
      String tok1 = signToken(mapper, kp1, "k1", userId, List.of("ticketing-api", "other"), t0);
      var v1 = verifier.verify(tok1, t0);
      assertTrue(v1.isPresent());
      assertEquals(userId, v1.get().userId());
      assertEquals(1, jwksFetches.get());

      // 2. Flood of 500 random unknown kids within cooldown causes ZERO extra JWKS fetches!
      for (int i = 0; i < 500; i++) {
        String bogus =
            signToken(mapper, kp2, "unknown-" + i, userId, "ticketing-api", t0.plusSeconds(1));
        assertTrue(verifier.verify(bogus, t0.plusSeconds(1)).isEmpty());
      }
      assertEquals(1, jwksFetches.get(), "Unknown kid flood must be throttled by cooldown");

      // 3. After full-snapshot TTL (>5 min), rotating JWKS to k2 only MUST evict revoked k1!
      currentJwksJson.set(jwksJson("k2", kp2));
      Instant tAfterTtl = t0.plusSeconds(360);
      String tok1Later = signToken(mapper, kp1, "k1", userId, "ticketing-api", tAfterTtl);
      assertTrue(
          verifier.verify(tok1Later, tAfterTtl).isEmpty(),
          "Revoked key k1 must be evicted on full-snapshot refresh");
      String tok2Later = signToken(mapper, kp2, "k2", userId, "ticketing-api", tAfterTtl);
      assertTrue(verifier.verify(tok2Later, tAfterTtl).isPresent(), "New key k2 must validate");
    } finally {
      server.stop(0);
    }
  }

  private static String jwksJson(String kid, KeyPair kp) {
    RSAPublicKey pub = (RSAPublicKey) kp.getPublic();
    return "{\"keys\":[{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\""
        + kid
        + "\",\"n\":\""
        + encodeUnsigned(pub.getModulus())
        + "\",\"e\":\""
        + encodeUnsigned(pub.getPublicExponent())
        + "\"}]}";
  }

  private static String encodeUnsigned(BigInteger bi) {
    byte[] raw = bi.toByteArray();
    byte[] unsigned =
        (raw.length > 1 && raw[0] == 0) ? Arrays.copyOfRange(raw, 1, raw.length) : raw;
    return URL_ENCODER.encodeToString(unsigned);
  }

  private static String signToken(
      ObjectMapper mapper, KeyPair kp, String kid, UUID userId, Object aud, Instant now)
      throws Exception {
    String header =
        URL_ENCODER.encodeToString(
            ("{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}")
                .getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", aud);
    claims.put("sub", userId.toString());
    claims.put("roles", List.of("CUSTOMER"));
    claims.put("groups", List.of(UUID.randomUUID().toString()));
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(600).getEpochSecond());
    String payload = URL_ENCODER.encodeToString(mapper.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(kp.getPrivate());
    sig.update(signingInput.getBytes(StandardCharsets.UTF_8));
    return signingInput + "." + URL_ENCODER.encodeToString(sig.sign());
  }

  private static KeyPair generateRsa() throws Exception {
    KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    return gen.generateKeyPair();
  }
}
