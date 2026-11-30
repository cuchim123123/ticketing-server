package ticketing.campaign.configuration;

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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public final class RsaJwtVerifier {
  private static final String ALG_RS256 = "RS256";
  private static final String SIGNATURE_ALGORITHM = "SHA256withRSA";
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();

  private final String issuer;
  private final String audience;
  private final RSAPublicKey staticPublicKey;
  private final URI jwksUri;
  private final ObjectMapper objectMapper;
  private final HttpClient httpClient;
  private final Map<String, RSAPublicKey> jwksCache = new ConcurrentHashMap<>();

  public RsaJwtVerifier(
      String issuer,
      String audience,
      String publicKeyPem,
      String jwksUri,
      ObjectMapper objectMapper) {
    if (issuer == null || issuer.isBlank()) {
      throw new IllegalArgumentException("JWT issuer is required");
    }
    if (audience == null || audience.isBlank()) {
      throw new IllegalArgumentException("JWT audience is required");
    }
    this.issuer = issuer;
    this.audience = audience;
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.staticPublicKey =
        (publicKeyPem != null && !publicKeyPem.isBlank()) ? parsePublicKey(publicKeyPem) : null;
    this.jwksUri = (jwksUri != null && !jwksUri.isBlank()) ? URI.create(jwksUri.trim()) : null;
    this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
  }

  public Optional<VerifiedPrincipal> verify(String token, Instant now) {
    if (token == null || token.isBlank()) {
      return Optional.empty();
    }
    String[] parts = token.split("\\.");
    if (parts.length != 3) {
      return Optional.empty();
    }
    try {
      Map<String, Object> header =
          objectMapper.readValue(
              URL_DECODER.decode(parts[0]), new TypeReference<Map<String, Object>>() {});
      if (!ALG_RS256.equals(header.get("alg"))) {
        return Optional.empty();
      }
      String kid = header.get("kid") instanceof String s ? s : null;
      RSAPublicKey verificationKey = resolveKey(kid);
      if (verificationKey == null) {
        return Optional.empty();
      }
      String signingInput = parts[0] + "." + parts[1];
      Signature verifier = Signature.getInstance(SIGNATURE_ALGORITHM);
      verifier.initVerify(verificationKey);
      verifier.update(signingInput.getBytes(StandardCharsets.UTF_8));
      if (!verifier.verify(URL_DECODER.decode(parts[2]))) {
        return Optional.empty();
      }
      Map<String, Object> claims =
          objectMapper.readValue(
              URL_DECODER.decode(parts[1]), new TypeReference<Map<String, Object>>() {});
      if (!issuer.equals(claims.get("iss")) || !audience.equals(claims.get("aud"))) {
        return Optional.empty();
      }
      if (!(claims.get("exp") instanceof Number expNumber)
          || !(claims.get("sub") instanceof String subText)) {
        return Optional.empty();
      }
      long epochNow = now.getEpochSecond();
      if (epochNow >= expNumber.longValue()) {
        return Optional.empty();
      }
      if (claims.get("nbf") instanceof Number nbfNumber && epochNow < nbfNumber.longValue()) {
        return Optional.empty();
      }
      UUID userId = UUID.fromString(subText);
      Set<String> roles =
          claims.get("roles") instanceof List<?> list
              ? list.stream().map(String::valueOf).collect(Collectors.toSet())
              : Set.of();
      Set<UUID> groupIds = new HashSet<>();
      if (claims.get("groups") instanceof List<?> gList) {
        for (Object item : gList) {
          groupIds.add(UUID.fromString(String.valueOf(item)));
        }
      }
      return Optional.of(new VerifiedPrincipal(userId, roles, groupIds));
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private RSAPublicKey resolveKey(String kid) {
    if (staticPublicKey != null) {
      return staticPublicKey;
    }
    if (jwksUri == null || kid == null || kid.isBlank()) {
      return null;
    }
    RSAPublicKey cached = jwksCache.get(kid);
    if (cached != null) {
      return cached;
    }
    refreshJwks();
    return jwksCache.get(kid);
  }

  private void refreshJwks() {
    try {
      HttpRequest request =
          HttpRequest.newBuilder(jwksUri).timeout(Duration.ofSeconds(2)).GET().build();
      HttpResponse<byte[]> response =
          httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
      if (response.statusCode() != 200) {
        return;
      }
      Map<String, Object> doc =
          objectMapper.readValue(response.body(), new TypeReference<Map<String, Object>>() {});
      if (!(doc.get("keys") instanceof List<?> keys)) {
        return;
      }
      KeyFactory factory = KeyFactory.getInstance("RSA");
      for (Object item : keys) {
        if (item instanceof Map<?, ?> keyMap
            && "RSA".equals(keyMap.get("kty"))
            && keyMap.get("kid") instanceof String k
            && keyMap.get("n") instanceof String nStr
            && keyMap.get("e") instanceof String eStr) {
          BigInteger modulus = new BigInteger(1, URL_DECODER.decode(nStr));
          BigInteger exponent = new BigInteger(1, URL_DECODER.decode(eStr));
          RSAPublicKey pub =
              (RSAPublicKey) factory.generatePublic(new RSAPublicKeySpec(modulus, exponent));
          jwksCache.put(k, pub);
        }
      }
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      // Fail closed on unreachable JWKS without throwing unhandled errors into filter chain.
      return;
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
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

  public record VerifiedPrincipal(UUID userId, Set<String> roles, Set<UUID> groupIds) {
    public VerifiedPrincipal {
      roles = Set.copyOf(roles);
      groupIds = Set.copyOf(groupIds);
    }
  }
}
