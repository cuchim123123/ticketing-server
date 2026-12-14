package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public class JpaRefreshSessionStore implements RefreshSessionStore {
  private static final int TOKEN_BYTES = 32;

  private final SpringDataRefreshSessionRepository repository;
  private final Duration refreshTtl;
  private final SecureRandom secureRandom = new SecureRandom();

  public JpaRefreshSessionStore(
      SpringDataRefreshSessionRepository repository, Duration refreshTtl) {
    this.repository = Objects.requireNonNull(repository, "repository must not be null");
    this.refreshTtl = Objects.requireNonNull(refreshTtl, "refreshTtl must not be null");
  }

  @Override
  public String issueRefreshToken(UserId userId, Instant now) {
    UUID sessionId = UuidGenerator.nextUuidV7();
    return issueInFamily(sessionId, userId, sessionId, now);
  }

  @Override
  public Optional<RotatedSession> rotate(String rawRefreshToken, Instant now) {
    Optional<RefreshSessionJpaEntity> existingOpt =
        repository.findByTokenHash(sha256Hex(rawRefreshToken));
    if (existingOpt.isEmpty()) {
      return Optional.empty();
    }
    RefreshSessionJpaEntity existing = existingOpt.get();
    if (existing.getRevokedAt() != null) {
      // Reuse of a previously rotated or revoked token: revoke entire session family atomically.
      repository.revokeFamily(existing.getSessionFamilyId(), now);
      return Optional.empty();
    }
    if (!existing.getExpiresAt().isAfter(now)) {
      return Optional.empty();
    }
    UUID replacementId = UuidGenerator.nextUuidV7();
    int updated = repository.rotateIfActive(existing.getId(), replacementId, now);
    if (updated == 0) {
      // Concurrent race or reuse detected on the same token.
      repository.revokeFamily(existing.getSessionFamilyId(), now);
      return Optional.empty();
    }
    UserId userId = new UserId(existing.getUserId());
    String replacementToken =
        issueInFamily(replacementId, userId, existing.getSessionFamilyId(), now);
    return Optional.of(new RotatedSession(userId, replacementToken));
  }

  @Override
  public void revoke(String rawRefreshToken, Instant now) {
    repository
        .findByTokenHash(sha256Hex(rawRefreshToken))
        .ifPresent(session -> repository.revokeSingleIfActive(session.getId(), now));
  }

  @Override
  public int revokeAllForUser(UserId userId, Instant now) {
    Objects.requireNonNull(userId, "userId must not be null");
    Objects.requireNonNull(now, "now must not be null");
    return repository.revokeAllForUser(userId.value(), now);
  }

  private String issueInFamily(UUID sessionId, UserId userId, UUID familyId, Instant now) {
    String rawToken = generateOpaqueToken();
    repository.saveAndFlush(
        new RefreshSessionJpaEntity(
            sessionId, userId.value(), familyId, sha256Hex(rawToken), now.plus(refreshTtl), now));
    return rawToken;
  }

  private String generateOpaqueToken() {
    byte[] bytes = new byte[TOKEN_BYTES];
    secureRandom.nextBytes(bytes);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
  }

  private static String sha256Hex(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 unavailable", ex);
    }
  }
}
