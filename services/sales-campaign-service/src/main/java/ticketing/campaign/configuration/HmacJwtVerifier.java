package ticketing.campaign.configuration;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

public final class HmacJwtVerifier {
  private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();

  private final String issuer;
  private final byte[] secretBytes;
  private final ObjectMapper objectMapper;

  public HmacJwtVerifier(String issuer, String signingSecret, ObjectMapper objectMapper) {
    if (issuer == null || issuer.isBlank()) {
      throw new IllegalArgumentException("JWT issuer is required");
    }
    if (signingSecret == null || signingSecret.getBytes(StandardCharsets.UTF_8).length < 32) {
      throw new IllegalArgumentException("JWT signing secret must be at least 32 bytes");
    }
    this.issuer = issuer;
    this.secretBytes = signingSecret.getBytes(StandardCharsets.UTF_8);
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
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
          || !(claims.get("sub") instanceof String subText)) {
        return Optional.empty();
      }
      if (now.getEpochSecond() >= expNumber.longValue()) {
        return Optional.empty();
      }
      UUID userId = UUID.fromString(subText);
      Object rawRoles = claims.get("roles");
      Set<String> roles =
          rawRoles instanceof List<?> list
              ? list.stream().map(String::valueOf).collect(Collectors.toSet())
              : Set.of();
      Object rawGroups = claims.get("groups");
      Set<UUID> groups =
          rawGroups instanceof List<?> list
              ? list.stream()
                  .map(g -> UUID.fromString(String.valueOf(g)))
                  .collect(Collectors.toSet())
              : Set.of();
      return Optional.of(new VerifiedPrincipal(userId, roles, groups));
    } catch (IOException | GeneralSecurityException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private byte[] sign(String signingInput) throws GeneralSecurityException {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(secretBytes, "HmacSHA256"));
    return mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
  }

  public record VerifiedPrincipal(UUID userId, Set<String> roles, Set<UUID> groupIds) {
    public VerifiedPrincipal {
      roles = Set.copyOf(roles);
      groupIds = Set.copyOf(groupIds);
    }
  }
}
