package ticketing.inventoryreservation.configuration;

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

/**
 * Hardened RS256/JWKS verifier with single-flight coalesced JWKS refresh, unknown-kid cooldown (DoS
 * protection), periodic full-snapshot replacement (evicts rotated/revoked keys), and RFC 7519
 * string-or-array {@code aud} validation.
 */
public final class RsaJwtVerifier {
  private static final String ALG_RS256 = "RS256";
  private static final String SIGNATURE_ALGORITHM = "SHA256withRSA";
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();
  private static final long UNKNOWN_KID_COOLDOWN_MS = Duration.ofSeconds(15).toMillis();
  private static final long COLD_START_RETRY_COOLDOWN_MS = 250L;
  private static final long SNAPSHOT_TTL_MS = Duration.ofMinutes(5).toMillis();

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

  public RsaJwtVerifier(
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

  private static final TypeReference<Map<String, Object>> JSON_MAP_TYPE =
      new JsonMapTypeReference();

  private static final class JsonMapTypeReference extends TypeReference<Map<String, Object>> {}

  public Optional<VerifiedPrincipal> verify(String token, Instant now) {
    return verifyWithAudience(token, audience, now);
  }

  public Optional<VerifiedPrincipal> verifyWithAudience(
      String token, String expectedAudience, Instant now) {
    if (token == null
        || token.isBlank()
        || expectedAudience == null
        || expectedAudience.isBlank()) {
      return Optional.empty();
    }
    String[] parts = token.split("\\.");
    if (parts.length != 3) {
      return Optional.empty();
    }
    try {
      Map<String, Object> header =
          objectMapper.readValue(URL_DECODER.decode(parts[0]), JSON_MAP_TYPE);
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
      Map<String, Object> claims =
          objectMapper.readValue(URL_DECODER.decode(parts[1]), JSON_MAP_TYPE);
      if (!issuer.equals(claims.get("iss"))
          || !matchesAudience(claims.get("aud"), expectedAudience)) {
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
      Set<String> roles = extractStringSet(claims.get("roles"));
      Set<String> groups = extractStringSet(claims.get("groups"));
      Instant expiresAt = Instant.ofEpochSecond(exp.longValue());
      UUID campaignId =
          claims.get("cid") instanceof String cidStr && !cidStr.isBlank()
              ? UUID.fromString(cidStr)
              : null;
      String scope = claims.get("scope") instanceof String sc && !sc.isBlank() ? sc : null;
      long eligibilityVersion = claims.get("ev") instanceof Number evNum ? evNum.longValue() : 0L;
      return Optional.of(
          new VerifiedPrincipal(
              userId, roles, groups, expiresAt, campaignId, scope, eligibilityVersion));
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private static boolean matchesAudience(Object audClaim, String expectedAudience) {
    if (audClaim instanceof String s) {
      return expectedAudience.equals(s);
    }
    if (audClaim instanceof List<?> list) {
      for (Object item : list) {
        if (expectedAudience.equals(item)) {
          return true;
        }
      }
    }
    return false;
  }

  private static Set<String> extractStringSet(Object raw) {
    if (raw instanceof List<?> list) {
      return list.stream().map(String::valueOf).collect(Collectors.toSet());
    }
    return Set.of();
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
      Map<String, Object> doc = objectMapper.readValue(response.body(), JSON_MAP_TYPE);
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
      // Replace entire snapshot so removed/revoked keys are evicted immediately!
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

  public record VerifiedPrincipal(
      UUID userId,
      Set<String> roles,
      Set<String> groups,
      Instant expiresAt,
      UUID campaignId,
      String scope,
      long eligibilityVersion) {
    public VerifiedPrincipal {
      roles = roles == null ? Set.of() : Set.copyOf(roles);
      groups = groups == null ? Set.of() : Set.copyOf(groups);
    }

    public VerifiedPrincipal(
        UUID userId,
        Set<String> roles,
        Set<String> groups,
        Instant expiresAt,
        UUID campaignId,
        String scope) {
      this(userId, roles, groups, expiresAt, campaignId, scope, 0L);
    }

    public VerifiedPrincipal(
        UUID userId, Set<String> roles, Set<String> groups, Instant expiresAt) {
      this(userId, roles, groups, expiresAt, null, null, 0L);
    }

    public VerifiedPrincipal(UUID userId, Set<String> roles) {
      this(userId, roles, Set.of(), Instant.EPOCH, null, null, 0L);
    }
  }
}
