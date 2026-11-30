package ticketing.identity.modules.account.infrastructure.security;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.models.JwkKey;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.AuthorizationLeaseIssuer;
import ticketing.identity.modules.account.application.ports.outbound.JwksProvider;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;

public final class RsaJwtAccessTokenService
    implements AccessTokenIssuer, AuthorizationLeaseIssuer, JwksProvider {
  private static final String ALG_RS256 = "RS256";
  private static final String SIGNATURE_ALGORITHM = "SHA256withRSA";
  private static final String LEASE_AUDIENCE = "ticketing-inventory";
  private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();

  private final String issuer;
  private final String audience;
  private final String keyId;
  private final PrivateKey privateKey;
  private final RSAPublicKey publicKey;
  private final Duration accessTokenTtl;
  private final Duration authorizationLeaseTtl;
  private final ObjectMapper objectMapper;

  public RsaJwtAccessTokenService(
      String issuer,
      String audience,
      String keyId,
      String privateKeyPem,
      Duration accessTokenTtl,
      Duration authorizationLeaseTtl,
      ObjectMapper objectMapper) {
    if (issuer == null || issuer.isBlank()) {
      throw new IllegalArgumentException("JWT issuer is required");
    }
    if (audience == null || audience.isBlank()) {
      throw new IllegalArgumentException("JWT audience is required");
    }
    if (keyId == null || keyId.isBlank()) {
      throw new IllegalArgumentException("JWT keyId is required");
    }
    this.issuer = issuer;
    this.audience = audience;
    this.keyId = keyId;
    this.accessTokenTtl = Objects.requireNonNull(accessTokenTtl, "accessTokenTtl required");
    this.authorizationLeaseTtl =
        Objects.requireNonNull(authorizationLeaseTtl, "authorizationLeaseTtl required");
    if (authorizationLeaseTtl.toSeconds() > 15) {
      throw new IllegalArgumentException("Authorization lease TTL must not exceed 15 seconds");
    }
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    KeyPair keyPair = loadOrGenerateKeyPair(privateKeyPem);
    this.privateKey = keyPair.getPrivate();
    this.publicKey = (RSAPublicKey) keyPair.getPublic();
  }

  @Override
  public IssuedAccessToken issue(User user, Instant now) {
    Instant expiresAt = now.plus(accessTokenTtl);
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", issuer);
    claims.put("aud", audience);
    claims.put("sub", user.id().value().toString());
    claims.put("jti", UUID.randomUUID().toString());
    claims.put("roles", user.roles().stream().map(RoleCode::name).sorted().toList());
    claims.put("ev", user.eligibilityVersion());
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", expiresAt.getEpochSecond());
    return new IssuedAccessToken(signJwt(claims), expiresAt);
  }

  @Override
  public IssuedAuthorizationLease issueLease(
      UUID userId,
      long eligibilityVersion,
      Set<UUID> groupIds,
      UUID campaignId,
      String scope,
      Instant now) {
    Instant expiresAt = now.plus(authorizationLeaseTtl);
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", issuer);
    claims.put("aud", LEASE_AUDIENCE);
    claims.put("sub", userId.toString());
    claims.put("jti", UUID.randomUUID().toString());
    claims.put("ev", eligibilityVersion);
    claims.put("groups", groupIds.stream().map(UUID::toString).sorted().toList());
    claims.put("cid", campaignId.toString());
    claims.put("scope", scope);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", expiresAt.getEpochSecond());
    return new IssuedAuthorizationLease(signJwt(claims), keyId, eligibilityVersion, now, expiresAt);
  }

  @Override
  public List<JwkKey> publicKeys() {
    return List.of(
        new JwkKey(
            "RSA",
            "sig",
            ALG_RS256,
            keyId,
            encodeUnsignedBigInt(publicKey.getModulus()),
            encodeUnsignedBigInt(publicKey.getPublicExponent())));
  }

  public Optional<VerifiedToken> verify(String token, Instant now) {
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
      if (!ALG_RS256.equals(header.get("alg")) || !keyId.equals(header.get("kid"))) {
        return Optional.empty();
      }
      String signingInput = parts[0] + "." + parts[1];
      Signature verifier = Signature.getInstance(SIGNATURE_ALGORITHM);
      verifier.initVerify(publicKey);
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
          || !(claims.get("nbf") instanceof Number nbfNumber)
          || !(claims.get("ev") instanceof Number evNumber)
          || !(claims.get("sub") instanceof String subText)) {
        return Optional.empty();
      }
      long epochNow = now.getEpochSecond();
      if (epochNow >= expNumber.longValue() || epochNow < nbfNumber.longValue()) {
        return Optional.empty();
      }
      UUID userId = UUID.fromString(subText);
      Object rawRoles = claims.get("roles");
      Set<String> roles =
          rawRoles instanceof List<?> list
              ? list.stream().map(String::valueOf).collect(Collectors.toSet())
              : Set.of();
      return Optional.of(new VerifiedToken(userId, roles, evNumber.longValue()));
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private String signJwt(Map<String, Object> claims) {
    Map<String, Object> header = new LinkedHashMap<>();
    header.put("alg", ALG_RS256);
    header.put("typ", "JWT");
    header.put("kid", keyId);
    try {
      String encodedHeader = URL_ENCODER.encodeToString(objectMapper.writeValueAsBytes(header));
      String encodedPayload = URL_ENCODER.encodeToString(objectMapper.writeValueAsBytes(claims));
      String signingInput = encodedHeader + "." + encodedPayload;
      Signature signer = Signature.getInstance(SIGNATURE_ALGORITHM);
      signer.initSign(privateKey);
      signer.update(signingInput.getBytes(StandardCharsets.UTF_8));
      String encodedSig = URL_ENCODER.encodeToString(signer.sign());
      return signingInput + "." + encodedSig;
    } catch (IOException | GeneralSecurityException ex) {
      throw new IllegalStateException("Failed to sign RS256 JWT", ex);
    }
  }

  private static KeyPair loadOrGenerateKeyPair(String privateKeyPem) {
    try {
      if (privateKeyPem == null || privateKeyPem.isBlank()) {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
      }
      String stripped =
          privateKeyPem
              .replace("-----BEGIN PRIVATE KEY-----", "")
              .replace("-----END PRIVATE KEY-----", "")
              .replaceAll("\\s+", "");
      byte[] der = Base64.getDecoder().decode(stripped);
      KeyFactory factory = KeyFactory.getInstance("RSA");
      PrivateKey priv = factory.generatePrivate(new PKCS8EncodedKeySpec(der));
      if (!(priv instanceof RSAPrivateCrtKey crtKey)) {
        throw new IllegalArgumentException("Private key must be an RSA CRT private key");
      }
      RSAPublicKey pub =
          (RSAPublicKey)
              factory.generatePublic(
                  new RSAPublicKeySpec(crtKey.getModulus(), crtKey.getPublicExponent()));
      return new KeyPair(pub, priv);
    } catch (GeneralSecurityException | IllegalArgumentException ex) {
      throw new IllegalStateException("Failed to initialize RSA JWT signing keypair", ex);
    }
  }

  private static String encodeUnsignedBigInt(BigInteger value) {
    byte[] raw = value.toByteArray();
    byte[] unsigned =
        (raw.length > 1 && raw[0] == 0) ? Arrays.copyOfRange(raw, 1, raw.length) : raw;
    return URL_ENCODER.encodeToString(unsigned);
  }

  public record VerifiedToken(UUID userId, Set<String> roles, long eligibilityVersion) {
    public VerifiedToken {
      roles = Set.copyOf(roles);
    }
  }
}
