package ticketing.apigateway.modules.routing.infrastructure.security;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.RSAPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import ticketing.apigateway.modules.routing.application.models.VerifiedActor;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;

/**
 * Hardened RS256/JWKS verifier with single-flight coalesced JWKS refresh, unknown-kid cooldown,
 * full-snapshot key replacement (evicting revoked keys), and RFC 7519 string-or-array {@code aud}.
 */
public final class RsaJwksTokenVerifier implements TokenVerifierPort {
  private static final String ALG_RS256 = "RS256";
  private static final String SIGNATURE_ALGORITHM = "SHA256withRSA";
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();
  private static final long UNKNOWN_KID_COOLDOWN_MS = Duration.ofSeconds(15).toMillis();
  private static final long COLD_START_RETRY_COOLDOWN_MS = 250L;
  private static final long SNAPSHOT_TTL_MS = Duration.ofMinutes(5).toMillis();
  private static final TypeReference<Map<String, Object>> JSON_MAP = new JsonMapTypeReference();

  private static final class JsonMapTypeReference extends TypeReference<Map<String, Object>> {}

  private final String issuer;
  private final String audience;
  private final RSAPublicKey staticPublicKey;
  private final URI jwksUri;
  private final ObjectMapper objectMapper;
  private final HttpClient httpClient;
  private final ReentrantLock refreshLock = new ReentrantLock();
  private final AtomicLong lastRefreshEpochMs = new AtomicLong(Long.MIN_VALUE);
  private final AtomicLong lastAttemptEpochMs = new AtomicLong(Long.MIN_VALUE);
  private volatile Map<String, RSAPublicKey> jwksSnapshot = Map.of();

  public RsaJwksTokenVerifier(
      String issuer,
      String audience,
      String publicKeyPem,
      String jwksUri,
      ObjectMapper objectMapper) {
    this.issuer = Objects.requireNonNull(issuer, "issuer required");
    this.audience = Objects.requireNonNull(audience, "audience required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.staticPublicKey =
        (publicKeyPem != null && !publicKeyPem.isBlank()) ? parsePublicKey(publicKeyPem) : null;
    this.jwksUri = (jwksUri != null && !jwksUri.isBlank()) ? URI.create(jwksUri.trim()) : null;
    this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
  }

  @Override
  public Optional<VerifiedActor> verify(String token, Instant now) {
    if (token == null || token.isBlank()) {
      return Optional.empty();
    }
    String[] parts = token.split("\\.");
    if (parts.length != 3) {
      return Optional.empty();
    }
    try {
      Map<String, Object> header = objectMapper.readValue(URL_DECODER.decode(parts[0]), JSON_MAP);
      if (!ALG_RS256.equals(header.get("alg"))) {
        return Optional.empty();
      }
      String kid = header.get("kid") instanceof String s ? s : null;
      RSAPublicKey key = resolveKey(kid, now);
      if (key == null) {
        return Optional.empty();
      }
      String signingInput = parts[0] + "." + parts[1];
      Signature verifier = Signature.getInstance(SIGNATURE_ALGORITHM);
      verifier.initVerify(key);
      verifier.update(signingInput.getBytes(StandardCharsets.UTF_8));
      if (!verifier.verify(URL_DECODER.decode(parts[2]))) {
        return Optional.empty();
      }
      Map<String, Object> claims = objectMapper.readValue(URL_DECODER.decode(parts[1]), JSON_MAP);
      if (!issuer.equals(claims.get("iss")) || !matchesAudience(claims.get("aud"), audience)) {
        return Optional.empty();
      }
      if (!(claims.get("exp") instanceof Number exp)
          || !(claims.get("sub") instanceof String sub)) {
        return Optional.empty();
      }
      long epochNow = now.getEpochSecond();
      if (epochNow >= exp.longValue()) {
        return Optional.empty();
      }
      if (claims.get("nbf") instanceof Number nbf && epochNow < nbf.longValue()) {
        return Optional.empty();
      }
      UUID userId = UUID.fromString(sub);
      Set<String> roles =
          claims.get("roles") instanceof List<?> list
              ? list.stream().map(String::valueOf).collect(Collectors.toSet())
              : Set.of();
      long eligibilityVersion = claims.get("ev") instanceof Number evNum ? evNum.longValue() : 0L;
      return Optional.of(new VerifiedActor(userId, roles, eligibilityVersion));
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private static boolean matchesAudience(Object audClaim, String expected) {
    if (audClaim instanceof String s) {
      return expected.equals(s);
    }
    if (audClaim instanceof List<?> list) {
      return list.stream().anyMatch(expected::equals);
    }
    return false;
  }

  private RSAPublicKey resolveKey(String kid, Instant now) {
    if (staticPublicKey != null) {
      return staticPublicKey;
    }
    if (jwksUri == null || kid == null || kid.isBlank()) {
      return null;
    }
    long nowMs = now.toEpochMilli();
    long lastSuccess = lastRefreshEpochMs.get();
    long lastAttempt = lastAttemptEpochMs.get();
    Map<String, RSAPublicKey> snap = jwksSnapshot;
    RSAPublicKey cached = snap.get(kid);
    boolean neverLoaded = lastSuccess == Long.MIN_VALUE || snap.isEmpty();
    boolean expired = neverLoaded || (nowMs - lastSuccess) >= SNAPSHOT_TTL_MS;
    if (cached != null && !expired) {
      return cached;
    }
    long activeCooldownMs = snap.isEmpty() ? COLD_START_RETRY_COOLDOWN_MS : UNKNOWN_KID_COOLDOWN_MS;
    if (cached == null
        && lastAttempt != Long.MIN_VALUE
        && (nowMs - lastAttempt) < activeCooldownMs) {
      return null;
    }
    refreshJwksSingleFlight(nowMs);
    return jwksSnapshot.get(kid);
  }

  private void refreshJwksSingleFlight(long nowMs) {
    refreshLock.lock();
    try {
      long lastAttempt = lastAttemptEpochMs.get();
      long activeCooldownMs =
          jwksSnapshot.isEmpty() ? COLD_START_RETRY_COOLDOWN_MS : UNKNOWN_KID_COOLDOWN_MS;
      if (lastAttempt != Long.MIN_VALUE && (nowMs - lastAttempt) < activeCooldownMs) {
        return;
      }
      lastAttemptEpochMs.set(nowMs);
      HttpRequest request =
          HttpRequest.newBuilder(jwksUri).timeout(Duration.ofSeconds(2)).GET().build();
      HttpResponse<byte[]> response =
          httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
      if (response.statusCode() != 200) {
        return;
      }
      Map<String, Object> doc = objectMapper.readValue(response.body(), JSON_MAP);
      if (!(doc.get("keys") instanceof List<?> keys)) {
        return;
      }
      KeyFactory factory = KeyFactory.getInstance("RSA");
      Map<String, RSAPublicKey> next = new LinkedHashMap<>();
      for (Object item : keys) {
        if (item instanceof Map<?, ?> keyMap
            && "RSA".equals(keyMap.get("kty"))
            && keyMap.get("kid") instanceof String k
            && keyMap.get("n") instanceof String nStr
            && keyMap.get("e") instanceof String eStr) {
          RSAPublicKey pub =
              (RSAPublicKey)
                  factory.generatePublic(
                      new RSAPublicKeySpec(
                          new BigInteger(1, URL_DECODER.decode(nStr)),
                          new BigInteger(1, URL_DECODER.decode(eStr))));
          next.put(k, pub);
        }
      }
      if (!next.isEmpty()) {
        jwksSnapshot = Map.copyOf(next);
        lastRefreshEpochMs.set(nowMs);
      }
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return;
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    } finally {
      refreshLock.unlock();
    }
  }

  private static RSAPublicKey parsePublicKey(String pem) {
    try {
      String stripped =
          pem.replace("-----BEGIN PUBLIC KEY-----", "")
              .replace("-----END PUBLIC KEY-----", "")
              .replaceAll("\\s+", "");
      byte[] der = Base64.getDecoder().decode(stripped);
      return (RSAPublicKey)
          KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
    } catch (GeneralSecurityException | IllegalArgumentException ex) {
      throw new IllegalArgumentException("Invalid RSA public key PEM", ex);
    }
  }
}
