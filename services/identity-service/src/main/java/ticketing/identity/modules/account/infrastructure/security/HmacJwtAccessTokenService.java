package ticketing.identity.modules.account.infrastructure.security;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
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
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;

public final class HmacJwtAccessTokenService implements AccessTokenIssuer {
  private static final String HEADER_JSON = "{\"alg\":\"HS256\",\"typ\":\"JWT\"}";
  private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();

  private final String issuer;
  private final byte[] secretBytes;
  private final Duration accessTokenTtl;
  private final ObjectMapper objectMapper;

  public HmacJwtAccessTokenService(
      String issuer, String signingSecret, Duration accessTokenTtl, ObjectMapper objectMapper) {
    if (issuer == null || issuer.isBlank()) {
      throw new IllegalArgumentException("JWT issuer is required");
    }
    if (signingSecret == null || signingSecret.getBytes(StandardCharsets.UTF_8).length < 32) {
      throw new IllegalArgumentException("JWT signing secret must be at least 32 bytes");
    }
    this.issuer = issuer;
    this.secretBytes = signingSecret.getBytes(StandardCharsets.UTF_8);
    this.accessTokenTtl = Objects.requireNonNull(accessTokenTtl, "accessTokenTtl must not be null");
    this.objectMapper =
        Objects.requireNonNull(objectMapper, "objectMapper must not be null").copy();
  }

  @Override
  public IssuedAccessToken issue(User user, Instant now) {
    Instant expiresAt = now.plus(accessTokenTtl);
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", issuer);
    claims.put("sub", user.id().value().toString());
    claims.put("roles", user.roles().stream().map(RoleCode::name).sorted().toList());
    claims.put("ev", user.eligibilityVersion());
    claims.put("iat", now.getEpochSecond());
    claims.put("exp", expiresAt.getEpochSecond());
    try {
      String encodedHeader =
          URL_ENCODER.encodeToString(HEADER_JSON.getBytes(StandardCharsets.UTF_8));
      String encodedPayload = URL_ENCODER.encodeToString(objectMapper.writeValueAsBytes(claims));
      String signingInput = encodedHeader + "." + encodedPayload;
      String signature = URL_ENCODER.encodeToString(sign(signingInput));
      return new IssuedAccessToken(signingInput + "." + signature, expiresAt);
    } catch (IOException | GeneralSecurityException ex) {
      throw new IllegalStateException("Failed to sign access token", ex);
    }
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
      String signingInput = parts[0] + "." + parts[1];
      byte[] expected = sign(signingInput);
      byte[] actual = URL_DECODER.decode(parts[2]);
      if (!MessageDigest.isEqual(expected, actual)) {
        return Optional.empty();
      }
      Map<String, Object> claims =
          objectMapper.readValue(
              URL_DECODER.decode(parts[1]), new TypeReference<Map<String, Object>>() {});
      if (!issuer.equals(claims.get("iss"))) {
        return Optional.empty();
      }
      if (!(claims.get("exp") instanceof Number expNumber)
          || !(claims.get("ev") instanceof Number evNumber)
          || !(claims.get("sub") instanceof String subText)) {
        return Optional.empty();
      }
      if (now.getEpochSecond() >= expNumber.longValue()) {
        return Optional.empty();
      }
      UUID userId = UUID.fromString(subText);
      long eligibilityVersion = evNumber.longValue();
      Object rawRoles = claims.get("roles");
      Set<String> roles =
          rawRoles instanceof List<?> list
              ? list.stream().map(String::valueOf).collect(java.util.stream.Collectors.toSet())
              : Set.of();
      return Optional.of(new VerifiedToken(userId, roles, eligibilityVersion));
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private byte[] sign(String signingInput) throws GeneralSecurityException {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(secretBytes, "HmacSHA256"));
    return mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
  }

  public record VerifiedToken(UUID userId, Set<String> roles, long eligibilityVersion) {
    public VerifiedToken {
      roles = Set.copyOf(roles);
    }
  }
}
