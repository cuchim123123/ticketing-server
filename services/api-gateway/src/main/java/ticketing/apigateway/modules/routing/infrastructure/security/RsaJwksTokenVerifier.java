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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import ticketing.apigateway.modules.routing.application.models.VerifiedActor;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;

public final class RsaJwksTokenVerifier implements TokenVerifierPort {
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
      Map<String, Object> header =
          objectMapper.readValue(
              URL_DECODER.decode(parts[0]), new TypeReference<Map<String, Object>>() {});
      if (!ALG_RS256.equals(header.get("alg"))) {
        return Optional.empty();
      }
      String kid = header.get("kid") instanceof String s ? s : null;
      RSAPublicKey key = resolveKey(kid);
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
          objectMapper.readValue(
              URL_DECODER.decode(parts[1]), new TypeReference<Map<String, Object>>() {});
      if (!issuer.equals(claims.get("iss")) || !audience.equals(claims.get("aud"))) {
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
      return Optional.of(new VerifiedActor(userId, roles));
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
          RSAPublicKey pub =
              (RSAPublicKey)
                  factory.generatePublic(
                      new RSAPublicKeySpec(
                          new BigInteger(1, URL_DECODER.decode(nStr)),
                          new BigInteger(1, URL_DECODER.decode(eStr))));
          jwksCache.put(k, pub);
        }
      }
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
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
}
